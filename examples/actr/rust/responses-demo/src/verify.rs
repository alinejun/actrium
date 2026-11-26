use std::time::Duration;

use anyhow::{Context, Result, bail, ensure};

use crate::client::{Answer, ResponsesClient, question, update_context};
use crate::generated::actrium_responses_v1::{
    BeginUploadRequest, ContentPart, ContextManagement, CreateResponseRequest, FilePurpose,
    FileReference, IncompleteReason, ReasoningEffort, ReasoningOptions, Response, Status, Tool,
    UserContext, WebSearchCategory, content_part::Part, item::Kind, response_stream_frame::Event,
    web_search_call::Action,
};

const LINK: &str = "https://example.com/handbook";
const PIXEL_PNG: &[u8] = &[
    137, 80, 78, 71, 13, 10, 26, 10, 0, 0, 0, 13, 73, 72, 68, 82, 0, 0, 0, 1, 0, 0, 0, 1, 8, 4, 0,
    0, 0, 181, 28, 12, 2, 0, 0, 0, 11, 73, 68, 65, 84, 120, 218, 99, 100, 248, 15, 0, 1, 5, 1, 1,
    39, 24, 227, 54, 0, 0, 0, 0, 73, 69, 78, 68, 174, 66, 96, 130,
];

pub(crate) async fn run_live(client: &ResponsesClient) -> Result<()> {
    verify_live_search(client).await?;

    const CLUE: &str = "IndigoMoss";
    const FILE_VALUE: &str = "MapleOrbit";
    let attachment = client
        .upload(
            "project.txt",
            "text/plain",
            b"The attached project code is MapleOrbit.\n",
        )
        .await?;
    // Verify binary transfer independently of upstream media capabilities.
    let pixel = client.upload("pixel.png", "image/png", PIXEL_PNG).await?;
    ensure!(matches!(pixel.part, Some(Part::InputImage(_))));
    let mut history = vec![question(
        "The conversation clue is IndigoMoss. Read https://example.com/, report its page title with citation [1], and give the attached project code. Keep it short.",
        vec![attachment],
    )];
    let (text, first) = live_answer(
        client,
        CreateResponseRequest {
            input: history.clone(),
            tools: vec![Tool::ReadWebPage as i32],
            ..Default::default()
        },
    )
    .await?;
    ensure!(
        text.contains(FILE_VALUE),
        "model reply did not read the uploaded text: {text}"
    );
    ensure!(
        text.to_lowercase().contains("example domain"),
        "model reply did not use the webpage: {text}"
    );
    ensure!(first.output.iter().any(|item| matches!(
        item.kind.as_ref(), Some(Kind::WebSearchCall(call))
            if matches!(call.action.as_ref(), Some(Action::OpenPage(page)) if page.page_id.is_some())
    )), "the webpage did not receive a reusable reference");
    ensure!(first.output.iter().any(|item| matches!(
        item.kind.as_ref(), Some(Kind::Message(message)) if message.content.iter().any(
            |part| matches!(part.part.as_ref(), Some(Part::OutputText(text)) if !text.annotations.is_empty())
        )
    )), "model did not return a citation marker: {text}");
    println!("OK: live model, uploaded text, webpage reading and citations");

    update_context(&mut history, first.output)?;
    history.push(question(
        "What project code was in the attachment? Answer with only the code.",
        vec![],
    ));
    let (text, second) = live_answer(
        client,
        CreateResponseRequest {
            input: history.clone(),
            ..Default::default()
        },
    )
    .await?;
    ensure!(
        text.contains(FILE_VALUE),
        "the follow-up lost the attachment: {text}"
    );
    update_context(&mut history, second.output)?;
    println!("OK: reused previous reply, page and file references");

    history.push(question(
        "What was the conversation clue? Answer with only the clue.",
        vec![],
    ));
    let (text, third) = live_answer(
        client,
        CreateResponseRequest {
            input: history.clone(),
            context_management: Some(ContextManagement {
                compact_threshold: Some(1),
            }),
            ..Default::default()
        },
    )
    .await?;
    ensure!(
        text.contains(CLUE),
        "the compressed turn lost the clue: {text}"
    );
    let compaction = third
        .output
        .iter()
        .find_map(|item| match &item.kind {
            Some(Kind::Compaction(compaction)) => Some(compaction),
            _ => None,
        })
        .context("no live compaction result")?;
    ensure!(compaction.replaced_input_count >= 2 && !compaction.context.is_empty());
    update_context(&mut history, third.output)?;
    history.push(question("Repeat the conversation clue once more.", vec![]));
    let (text, _) = live_answer(
        client,
        CreateResponseRequest {
            input: history,
            ..Default::default()
        },
    )
    .await?;
    ensure!(
        text.contains(CLUE),
        "the model lost the clue when replaying compaction: {text}"
    );
    println!("OK: live context compaction and continuation");

    let mut stream = client
        .start_reply(CreateResponseRequest {
            input: vec![question(
                "Count from 1 to 1500, one number per line. Start with 1.",
                vec![],
            )],
            ..Default::default()
        })
        .await?;
    let stopped: Result<()> = async {
        loop {
            match stream.next().await? {
                Event::OutputTextDelta(_) => break,
                Event::ResponseCompleted(_)
                | Event::ResponseFailed(_)
                | Event::ResponseIncomplete(_) => {
                    bail!("generation ended before the cancellation check");
                }
                _ => {}
            }
        }
        ensure!(
            client.cancel(&stream.id).await?,
            "live generation was not cancelled"
        );
        Ok(())
    }
    .await;
    client.close_reply(&stream.id).await?;
    stopped?;
    println!("OK: cancelled an active model reply");
    println!("Live Responses protocol verification passed.");
    Ok(())
}

async fn verify_live_search(client: &ResponsesClient) -> Result<()> {
    #[derive(serde::Deserialize)]
    struct Beacon {
        round: u64,
        randomness: String,
    }

    let beacon: Beacon = reqwest::Client::builder()
        .timeout(Duration::from_secs(12))
        .build()?
        .get("https://api.drand.sh/public/latest")
        .send()
        .await?
        .error_for_status()?
        .json()
        .await?;
    ensure!(
        beacon.round > 0
            && beacon.randomness.len() == 64
            && beacon
                .randomness
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit()),
        "invalid public randomness reference"
    );
    let expected = beacon.randomness.to_ascii_lowercase();
    let question = question(
        format!(
            "请用联网工具打开公开的 drand 随机数服务页面 https://api.drand.sh/public/{} 。只输出响应 JSON 中 randomness 的完整 64 位十六进制值。如果你无法实际读取页面，只答 NOT_FOUND。不要猜测。",
            beacon.round
        ),
        vec![],
    );
    let request = CreateResponseRequest {
        input: vec![question],
        ..Default::default()
    };
    let (without_search, _) = live_answer(client, request.clone()).await?;
    ensure!(
        !without_search.to_ascii_lowercase().contains(&expected),
        "search-off request unexpectedly matched the public value for round {}",
        beacon.round
    );
    let (with_search, _) = live_answer(
        client,
        CreateResponseRequest {
            tools: vec![Tool::WebSearch as i32],
            ..request
        },
    )
    .await?;
    ensure!(
        with_search.to_ascii_lowercase().contains(&expected),
        "search-on request did not match the public value for round {}",
        beacon.round
    );
    println!(
        "OK: search on matched the public value for drand round {}; search off did not",
        beacon.round
    );
    Ok(())
}

async fn live_answer(
    client: &ResponsesClient,
    request: CreateResponseRequest,
) -> Result<(String, Response)> {
    let answer = client.answer(request).await?;
    let text = answer.text();
    let response = answer.terminal.context("missing response terminal event")?;
    ensure!(
        response.status() == Status::Completed,
        "live model did not complete: {:?}",
        response.error
    );
    ensure!(
        answer.text_deltas > 0 && !text.trim().is_empty(),
        "empty streamed answer"
    );
    Ok((text, response))
}

pub(crate) async fn run(client: &ResponsesClient) -> Result<()> {
    println!("Responses demo with a mock model.");
    let document = "Attachment bytes arrived in the model input.\n".repeat(1_000);
    let upload = client
        .begin_upload(BeginUploadRequest {
            filename: "notes.txt".into(),
            media_type: "text/plain".into(),
            size_bytes: document.len() as u64,
            purpose: FilePurpose::GeneralAttachment as i32,
        })
        .await?;
    ensure!(document.len() > 2 * upload.chunk_size_bytes as usize);
    // A finish RPC can arrive while file chunks are still being received.
    let (file_id, ()) = tokio::try_join!(
        client.finish_upload(&upload.stream_id),
        client.send_upload(&upload, document.as_bytes())
    )?;
    ensure!(client.finish_upload(&upload.stream_id).await? == file_id);
    let image = client.upload("pixel.png", "image/png", PIXEL_PNG).await?;
    ensure!(matches!(image.part, Some(Part::InputImage(_))));
    println!("OK: document fragments and image upload");

    let mut first = question(
        format!("Read {LINK} and check the files."),
        vec![
            ContentPart {
                part: Some(Part::InputFile(FileReference { file_id })),
            },
            image,
        ],
    );
    if let Some(Kind::Message(message)) = &mut first.kind {
        message.user_context = Some(UserContext {
            language: "English".into(),
            ..Default::default()
        });
    }
    let first_answer = client
        .answer(CreateResponseRequest {
            input: vec![first.clone()],
            instructions: Some("Use the provided files.".into()),
            reasoning: Some(ReasoningOptions {
                effort: ReasoningEffort::Low as i32,
            }),
            tools: vec![Tool::WebSearch as i32, Tool::ReadWebPage as i32],
            generate_title: true,
            ..Default::default()
        })
        .await?;
    let text = first_answer.text();
    ensure!(
        first_answer.text_deltas > 1
            && text.contains("Attachment bytes arrived in the model input")
            && text.contains(&format!("{} bytes", document.len()))
            && text.contains("pixel.png (image/png")
            && text.contains("Instructions: Use the provided files.")
            && text.contains("Language: English"),
        "streamed response is missing the supplied inputs"
    );
    let response = first_answer.terminal.context("missing final response")?;
    ensure!(
        response.status() == Status::Completed
            && response.title.is_some()
            && response.usage.is_some()
            && response.output.len() == 4,
        "wrong final response"
    );
    ensure!(
        matches!(&response.output[0].kind, Some(Kind::Reasoning(item)) if !item.summary.is_empty())
            && matches!(
                &response.output[2].kind,
                Some(Kind::WebSearchCall(call))
                    if call.category() == WebSearchCategory::PageRead
                        && matches!(&call.action, Some(Action::OpenPage(page)) if page.page_id.is_some())
            )
            && matches!(
                &response.output[3].kind,
                Some(Kind::Message(message)) if matches!(&message.content[0].part, Some(Part::OutputText(text)) if text.annotations.iter().any(|citation| citation.url == LINK))
            ),
        "missing reasoning, saved page or citation"
    );
    let Some(Kind::WebSearchCall(call)) = &response.output[1].kind else {
        bail!("missing search item");
    };
    let Some(Action::Search(search)) = &call.action else {
        bail!("missing search action");
    };
    let source = search.sources.first().context("missing search source")?;
    ensure!(
        call.category() == WebSearchCategory::DeepWeb
            && source.site_name.as_deref() == Some("Example")
            && source.site_icon.as_deref() == Some("https://example.com/favicon.ico"),
        "search category, site name or site icon was not preserved"
    );
    println!("OK: response creation, output items, text deltas, citation and completion");
    println!("{}", text.trim_end());

    let mut history = vec![first];
    history.extend(response.output);
    history.push(question("What did the file and page say?", vec![]));
    let follow_up = client
        .answer(CreateResponseRequest {
            input: history,
            tools: vec![Tool::WebSearch as i32],
            ..Default::default()
        })
        .await?;
    ensure!(
        follow_up.text().contains("Received 6 input items.")
            && follow_up.text().contains("Attachment: notes.txt")
            && follow_up.text().contains(&format!("Reused page: {LINK}"))
    );
    ensure!(
        follow_up.output.iter().any(|item| matches!(
            &item.kind,
            Some(Kind::WebSearchCall(call)) if call.category() == WebSearchCategory::Web
        )),
        "missing ordinary web search category"
    );
    println!("OK: web, deep web and page read categories, site name and icon");
    println!("OK: output items reused as input with earlier file and page IDs");

    verify_compaction(client).await?;

    let slow_question = question("[slow] Generate a response I can stop.", vec![]);
    let mut stream = client
        .start_reply(CreateResponseRequest {
            input: vec![slow_question.clone()],
            ..Default::default()
        })
        .await?;
    let mut partial = Answer::new(&stream.response_id);
    let stopped: Result<()> = async {
        while partial.text_deltas == 0 {
            partial.apply(stream.next().await?)?;
        }
        ensure!(client.cancel(&stream.id).await?, "reply did not stop");
        Ok(())
    }
    .await;
    client.close_reply(&stream.id).await?;
    stopped?;
    let prefix = partial.text();
    let mut continuation = vec![slow_question];
    continuation.extend(partial.partial_output());
    let resumed = client
        .answer(CreateResponseRequest {
            input: continuation,
            ..Default::default()
        })
        .await?;
    ensure!(
        resumed
            .text()
            .contains(&format!("Continuing after: {prefix}"))
    );

    let unfinished = client
        .begin_upload(BeginUploadRequest {
            filename: "unfinished.txt".into(),
            media_type: "text/plain".into(),
            size_bytes: 1,
            purpose: FilePurpose::GeneralAttachment as i32,
        })
        .await?;
    ensure!(client.cancel(&unfinished.stream_id).await?);
    ensure!(
        matches!(client.finish_upload(&unfinished.stream_id).await, Err(error) if error.to_string().starts_with("cancelled:"))
    );
    println!("OK: cancelled an upload and continued an interrupted assistant item");

    let incomplete = client
        .answer(CreateResponseRequest {
            input: vec![question("[limit] Stop at the output limit.", vec![])],
            ..Default::default()
        })
        .await?
        .terminal
        .context("missing incomplete response")?;
    ensure!(
        incomplete.status() == Status::Incomplete
            && incomplete.incomplete_reason() == IncompleteReason::MaxOutputTokens
    );
    let failed = client
        .answer(CreateResponseRequest {
            input: vec![question("[error] Show a generation error.", vec![])],
            ..Default::default()
        })
        .await?
        .terminal
        .context("missing failed response")?;
    ensure!(
        failed.status() == Status::Failed
            && failed
                .error
                .is_some_and(|error| error.code == "model_error")
    );
    let refusal = client
        .answer(CreateResponseRequest {
            input: vec![question("[refuse] Show a refusal content part.", vec![])],
            ..Default::default()
        })
        .await?;
    ensure!(refusal.output.iter().any(|item| {
        matches!(&item.kind, Some(Kind::Message(message)) if message.content.iter().any(|part| matches!(&part.part, Some(Part::Refusal(text)) if !text.is_empty())))
    }));
    println!("OK: incomplete, failed and refusal responses");
    println!("Responses protocol verification passed.");
    Ok(())
}

async fn verify_compaction(client: &ResponsesClient) -> Result<()> {
    let mut input = Vec::new();
    let context_management = Some(ContextManagement {
        compact_threshold: Some(1),
    });
    for text in [
        "The project codename is orchid.",
        "Keep this recent question in full.",
    ] {
        input.push(question(text, vec![]));
        let response = client
            .answer(CreateResponseRequest {
                input: input.clone(),
                context_management,
                ..Default::default()
            })
            .await?
            .terminal
            .context("missing response before compaction")?;
        ensure!(
            response.status() == Status::Completed
                && matches!(response.output.as_slice(), [item] if matches!(item.kind, Some(Kind::Message(_)))),
            "recent turns were compacted prematurely"
        );
        update_context(&mut input, response.output)?;
    }

    input.push(question("Use the project codename.", vec![]));
    let answer = client
        .answer(CreateResponseRequest {
            input: input.clone(),
            context_management,
            ..Default::default()
        })
        .await?;
    ensure!(answer.text().contains("Received 4 input items."));
    let response = answer.terminal.context("missing compaction response")?;
    let compaction = response.output.first().context("missing compaction item")?;
    ensure!(
        response.status() == Status::Completed
            && compaction.status() == Status::Completed
            && matches!(&compaction.kind, Some(Kind::Compaction(item)) if item.replaced_input_count == 2 && !item.context.is_empty()),
        "expected a completed compaction of the first two input items"
    );
    let expected = [
        std::slice::from_ref(compaction),
        &input[2..],
        &response.output[1..],
    ]
    .concat();
    update_context(&mut input, response.output)?;
    ensure!(
        input == expected,
        "compaction replaced the wrong input items"
    );

    input.push(question("What was the codename again?", vec![]));
    let follow_up = client
        .answer(CreateResponseRequest {
            input,
            context_management: Some(ContextManagement {
                compact_threshold: Some(u64::MAX),
            }),
            ..Default::default()
        })
        .await?;
    ensure!(
        follow_up
            .text()
            .contains("Earlier context: The project codename is orchid.")
            && matches!(follow_up.output.as_slice(), [item] if matches!(item.kind, Some(Kind::Message(_)))),
        "the model did not reuse the compacted context"
    );
    println!("OK: streamed compaction and continued with the compacted context");
    Ok(())
}
