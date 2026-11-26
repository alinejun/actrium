use std::{sync::Arc, time::Duration};

use actr_protocol::{ActorResult, ActrError};
use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::{OnceCell, mpsc};
use uuid::Uuid;

use crate::generated::actrium_responses_v1::{
    AnnotationAdded, CompactionItem, ContentPart, ContentPartEvent, IncompleteReason, Item,
    OpenPageAction, OutputItemEvent, OutputText, ReasoningItem, ReasoningSummaryDelta, Response,
    ResponseMessage, Role, SearchAction, Status, TextDelta, UrlCitation, Usage, UserContext,
    WebSearchCall, WebSearchCategory, WebSource, content_part::Part, item::Kind,
    response_stream_frame::Event, web_search_call::Action,
};

const SEARCH_URL: &str = "https://example.com/responses";

#[derive(Clone)]
pub(crate) struct File {
    pub(crate) id: String,
    pub(crate) filename: String,
    pub(crate) media_type: String,
    pub(crate) data: Bytes,
}

pub(crate) struct Page {
    pub(crate) action: OpenPageAction,
    pub(crate) fetched: OnceCell<crate::web::ReadablePage>,
}

impl Page {
    pub(crate) fn new(action: OpenPageAction) -> Self {
        Self {
            action,
            fetched: OnceCell::new(),
        }
    }
}

pub(crate) struct ModelInput {
    pub(crate) response_id: String,
    pub(crate) compact_input_count: usize,
    pub(crate) input: Vec<Item>,
    pub(crate) question: String,
    pub(crate) prefix: String,
    pub(crate) instructions: Option<String>,
    pub(crate) user_context: Option<UserContext>,
    pub(crate) files: Vec<File>,
    pub(crate) previous_pages: Vec<Arc<Page>>,
    pub(crate) opened_page: Option<Arc<Page>>,
    pub(crate) reasoning: bool,
    pub(crate) web_search: bool,
    pub(crate) generate_title: bool,
}

#[async_trait]
pub(crate) trait ResponseModel: Send + Sync {
    async fn generate(&self, input: ModelInput, events: &mpsc::Sender<Event>) -> ActorResult<()>;
}

pub(crate) struct MockModel;

#[async_trait]
impl ResponseModel for MockModel {
    async fn generate(
        &self,
        mut input: ModelInput,
        events: &mpsc::Sender<Event>,
    ) -> ActorResult<()> {
        let mut response = Response {
            id: input.response_id.clone(),
            status: Status::InProgress as i32,
            ..Default::default()
        };
        send(events, Event::ResponseCreated(response.clone())).await?;

        if input.question.starts_with("[error]") {
            return Err(ActrError::Unavailable("simulated model failure".into()));
        }
        if input.compact_input_count > 0 {
            let context = summarize_history(&input.input[..input.compact_input_count]);
            emit_compaction(events, &mut response, &mut input, context).await?;
        }
        let refused = input.question.starts_with("[refuse]");
        let incomplete = input.question.starts_with("[limit]") && input.prefix.is_empty();
        let delay = Duration::from_millis(
            if input.question.starts_with("[slow]") && input.prefix.is_empty() {
                1_000
            } else {
                55
            },
        );

        if !refused {
            if input.reasoning {
                emit_reasoning(events, &mut response).await?;
            }
            if input.web_search {
                let category = if input.reasoning {
                    WebSearchCategory::DeepWeb
                } else {
                    WebSearchCategory::Web
                };
                emit_tool(
                    events,
                    &mut response,
                    category,
                    Action::Search(SearchAction {
                        queries: vec![input.question.clone()],
                        sources: vec![WebSource {
                            url: SEARCH_URL.into(),
                            title: Some("Simulated search result".into()),
                            snippet: Some("The demo streams items over Actr.".into()),
                            site_name: Some("Example".into()),
                            site_icon: Some("https://example.com/favicon.ico".into()),
                        }],
                    }),
                )
                .await?;
            }
            if let Some(page) = &input.opened_page {
                emit_tool(
                    events,
                    &mut response,
                    WebSearchCategory::PageRead,
                    Action::OpenPage(OpenPageAction {
                        title: Some("Simulated page".into()),
                        ..page.action.clone()
                    }),
                )
                .await?;
            }
        }

        let index = response.output.len() as u32;
        let mut item = add_item(
            events,
            index,
            Kind::Message(ResponseMessage {
                role: Role::Assistant as i32,
                ..Default::default()
            }),
        )
        .await?;
        let initial = if refused {
            Part::Refusal(String::new())
        } else {
            Part::OutputText(OutputText::default())
        };
        send(
            events,
            Event::ContentPartAdded(part_event(&item, index, initial)),
        )
        .await?;

        let mut pieces = if refused {
            vec!["The mock model refused this request.".to_string()]
        } else {
            reply_pieces(&input)
        };
        if incomplete {
            pieces.truncate(1);
        }
        let mut text = String::new();
        for piece in pieces {
            tokio::time::sleep(delay).await;
            text.push_str(&piece);
            let delta = TextDelta {
                item_id: item.id.clone(),
                output_index: index,
                content_index: 0,
                delta: piece,
            };
            send(
                events,
                if refused {
                    Event::RefusalDelta(delta)
                } else {
                    Event::OutputTextDelta(delta)
                },
            )
            .await?;
        }
        let output_tokens = text.split_whitespace().count() as u64;
        let mut annotations = Vec::new();
        if !refused {
            let source = input.opened_page.as_ref().map_or_else(
                || {
                    input.web_search.then(|| {
                        (
                            SEARCH_URL.to_string(),
                            Some("Simulated search result".into()),
                        )
                    })
                },
                |page| Some((page.action.url.clone(), page.action.title.clone())),
            );
            if let Some((url, title)) = source {
                let annotation = UrlCitation {
                    url,
                    title,
                    start_index: 0,
                    end_index: text.chars().count() as u32,
                };
                send(
                    events,
                    Event::OutputTextAnnotationAdded(AnnotationAdded {
                        item_id: item.id.clone(),
                        output_index: index,
                        content_index: 0,
                        annotation_index: 0,
                        annotation: Some(annotation.clone()),
                    }),
                )
                .await?;
                annotations.push(annotation);
            }
        }
        let part = if refused {
            Part::Refusal(text)
        } else {
            Part::OutputText(OutputText { text, annotations })
        };
        send(
            events,
            Event::ContentPartDone(part_event(&item, index, part.clone())),
        )
        .await?;
        item.kind = Some(Kind::Message(ResponseMessage {
            role: Role::Assistant as i32,
            content: vec![ContentPart { part: Some(part) }],
            user_context: None,
        }));
        let status = if incomplete {
            Status::Incomplete
        } else {
            Status::Completed
        };
        finish_item(events, &mut response, item, status).await?;

        response.status = status as i32;
        response.title =
            (input.generate_title && !refused).then(|| input.question.chars().take(32).collect());
        response.usage = Some(Usage {
            input_tokens: input.question.split_whitespace().count() as u64,
            output_tokens,
        });
        if incomplete {
            response.incomplete_reason = IncompleteReason::MaxOutputTokens as i32;
            send(events, Event::ResponseIncomplete(response)).await
        } else {
            send(events, Event::ResponseCompleted(response)).await
        }
    }
}

pub(crate) async fn emit_compaction(
    events: &mpsc::Sender<Event>,
    response: &mut Response,
    input: &mut ModelInput,
    context: Vec<u8>,
) -> ActorResult<()> {
    let count = input.compact_input_count;
    let index = response.output.len();
    let mut item = add_item(
        events,
        index as u32,
        Kind::Compaction(CompactionItem::default()),
    )
    .await?;
    item.kind = Some(Kind::Compaction(CompactionItem {
        context,
        replaced_input_count: count as u32,
    }));
    finish_item(events, response, item, Status::Completed).await?;
    input
        .input
        .splice(..count, [response.output[index].clone()]);
    Ok(())
}

fn summarize_history(items: &[Item]) -> Vec<u8> {
    let mut excerpts = Vec::new();
    for item in items {
        match &item.kind {
            Some(Kind::Compaction(compaction)) => {
                let previous = String::from_utf8_lossy(&compaction.context);
                excerpts.push(previous.chars().take(128).collect::<String>());
            }
            Some(Kind::Message(message)) => {
                let text = message.content.iter().find_map(|part| match &part.part {
                    Some(Part::InputText(text) | Part::Refusal(text)) => Some(text.as_str()),
                    Some(Part::OutputText(output)) => Some(output.text.as_str()),
                    _ => None,
                });
                if let Some(text) = text.filter(|text| !text.trim().is_empty()) {
                    excerpts.push(text.trim().chars().take(80).collect());
                }
            }
            _ => {}
        }
    }
    if excerpts.is_empty() {
        return b"Earlier turns contained non-text items.".to_vec();
    }
    excerpts
        .join("\n")
        .chars()
        .take(256)
        .collect::<String>()
        .into_bytes()
}

async fn emit_reasoning(events: &mpsc::Sender<Event>, response: &mut Response) -> ActorResult<()> {
    let index = response.output.len() as u32;
    let mut item = add_item(events, index, Kind::Reasoning(ReasoningItem::default())).await?;
    let mut text = String::new();
    for part in [
        "Check the input items. ",
        "Look up the attachment and page references.",
    ] {
        text.push_str(part);
        send(
            events,
            Event::ReasoningSummaryTextDelta(ReasoningSummaryDelta {
                item_id: item.id.clone(),
                output_index: index,
                summary_index: 0,
                delta: part.into(),
            }),
        )
        .await?;
    }
    item.kind = Some(Kind::Reasoning(ReasoningItem {
        summary: vec![text],
    }));
    finish_item(events, response, item, Status::Completed).await
}

pub(crate) async fn emit_tool(
    events: &mpsc::Sender<Event>,
    response: &mut Response,
    category: WebSearchCategory,
    action: Action,
) -> ActorResult<()> {
    let start = match &action {
        Action::Search(search) => Action::Search(SearchAction {
            queries: search.queries.clone(),
            sources: vec![],
        }),
        Action::OpenPage(page) => Action::OpenPage(OpenPageAction {
            url: page.url.clone(),
            ..Default::default()
        }),
        Action::FindInPage(find) => Action::FindInPage(find.clone()),
    };
    let mut item = add_item(
        events,
        response.output.len() as u32,
        Kind::WebSearchCall(WebSearchCall {
            category: category as i32,
            action: Some(start),
        }),
    )
    .await?;
    item.kind = Some(Kind::WebSearchCall(WebSearchCall {
        category: category as i32,
        action: Some(action),
    }));
    finish_item(events, response, item, Status::Completed).await
}

pub(crate) async fn add_item(
    events: &mpsc::Sender<Event>,
    index: u32,
    kind: Kind,
) -> ActorResult<Item> {
    let item = Item {
        id: Uuid::new_v4().to_string(),
        status: Status::InProgress as i32,
        kind: Some(kind),
    };
    send(
        events,
        Event::OutputItemAdded(OutputItemEvent {
            output_index: index,
            item: Some(item.clone()),
        }),
    )
    .await?;
    Ok(item)
}

pub(crate) async fn finish_item(
    events: &mpsc::Sender<Event>,
    response: &mut Response,
    mut item: Item,
    status: Status,
) -> ActorResult<()> {
    item.status = status as i32;
    let output_index = response.output.len() as u32;
    response.output.push(item.clone());
    send(
        events,
        Event::OutputItemDone(OutputItemEvent {
            output_index,
            item: Some(item),
        }),
    )
    .await
}

pub(crate) fn part_event(item: &Item, index: u32, part: Part) -> ContentPartEvent {
    ContentPartEvent {
        item_id: item.id.clone(),
        output_index: index,
        content_index: 0,
        part: Some(ContentPart { part: Some(part) }),
    }
}

fn reply_pieces(input: &ModelInput) -> Vec<String> {
    let mut pieces = vec![
        format!("Mock reply: {}\n", input.question),
        format!("Received {} input items.\n", input.input.len()),
    ];
    if !input.prefix.is_empty() {
        pieces.push(format!("Continuing after: {}\n", input.prefix));
    }
    for item in &input.input {
        if let Some(Kind::Compaction(compaction)) = &item.kind {
            let context = String::from_utf8_lossy(&compaction.context);
            pieces.push(format!("Earlier context: {context}\n"));
        }
    }
    if let Some(instructions) = &input.instructions {
        pieces.push(format!("Instructions: {instructions}\n"));
    }
    if let Some(context) = &input.user_context {
        pieces.push(format!("Language: {}.\n", context.language));
    }
    for file in &input.files {
        pieces.push(format!(
            "Attachment: {} ({}, {} bytes).\n",
            file.filename,
            file.media_type,
            file.data.len()
        ));
        if file.media_type.starts_with("text/")
            && let Ok(text) = std::str::from_utf8(&file.data)
        {
            pieces.push(format!(
                "Attachment text: {}\n",
                text.chars().take(100).collect::<String>()
            ));
        }
    }
    for page in &input.previous_pages {
        pieces.push(format!("Reused page: {}\n", page.action.url));
    }
    if let Some(page) = &input.opened_page {
        pieces.push(format!("Simulated page: {}\n", page.action.url));
    }
    pieces
}

pub(crate) async fn send(events: &mpsc::Sender<Event>, event: Event) -> ActorResult<()> {
    events
        .send(event)
        .await
        .map_err(|_| ActrError::Unavailable("response stream ended".into()))
}
