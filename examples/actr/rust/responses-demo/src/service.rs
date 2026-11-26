use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use actr_framework::{Context, Dest};
use actr_protocol::{ActorResult, ActrError, ActrId, DataChunk, PayloadType};
use async_trait::async_trait;
use prost::Message;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::generated::actrium_responses_v1::{
    ApiError, BeginUploadRequest, BeginUploadResponse, CancelStreamRequest, CancelStreamResponse,
    CreateResponseRequest, CreateResponseResponse, FilePurpose, FinishUploadRequest,
    FinishUploadResponse, OpenPageAction, ReasoningEffort, Response, ResponseStream,
    ResponseStreamFrame, Role, Status, Tool, UploadStream, begin_upload_response,
    content_part::Part, create_response_response, finish_upload_response, item::Kind,
    response_stream_frame::Event, web_search_call::Action,
};
use crate::generated::responses_actor::ResponsesServiceHandler;
use crate::model::{File, ModelInput, Page, ResponseModel};

const MAX_FILE_SIZE: u64 = 16 * 1024 * 1024;
const CHUNK_SIZE: usize = 16 * 1024;

pub(crate) struct ResponsesService {
    state: Arc<Mutex<State>>,
    model: Arc<dyn ResponseModel>,
    compact_threshold: u64,
    packaged: bool,
}

#[derive(Default)]
struct State {
    replies: HashMap<String, (ActrId, CancellationToken)>,
    uploads: HashMap<String, Arc<Upload>>,
    files: HashMap<String, (ActrId, File)>,
    pages: HashMap<String, (ActrId, Arc<Page>)>,
}

struct Upload {
    owner: ActrId,
    request: BeginUploadRequest,
    received: Mutex<UploadState>,
}

enum UploadState {
    Receiving { bytes: Vec<u8>, next_sequence: u64 },
    Finished(String),
    Failed(ApiError),
}

impl ResponsesService {
    pub(crate) fn new(
        model: Arc<dyn ResponseModel>,
        compact_threshold: u64,
        packaged: bool,
    ) -> Self {
        Self {
            state: Arc::default(),
            model,
            compact_threshold,
            packaged,
        }
    }

    pub(crate) fn cancel_all(&self) {
        let uploads = {
            let state = self.state.lock().unwrap();
            for (_, token) in state.replies.values() {
                token.cancel();
            }
            state.uploads.values().cloned().collect::<Vec<_>>()
        };
        for upload in uploads {
            upload.cancel();
        }
    }
}

#[async_trait]
impl ResponsesServiceHandler for ResponsesService {
    async fn create_response<C: Context>(
        &self,
        request: CreateResponseRequest,
        ctx: &C,
    ) -> ActorResult<CreateResponseResponse> {
        let owner = caller(ctx)?;
        let stream_id = request.receive_stream_id.clone();
        let cancel = CancellationToken::new();
        let input = {
            let mut state = self.state.lock().unwrap();
            match state.prepare(owner.clone(), request, self.compact_threshold) {
                Ok(input) => {
                    state
                        .replies
                        .insert(stream_id.clone(), (owner.clone(), cancel.clone()));
                    input
                }
                Err(error) => {
                    return Ok(CreateResponseResponse {
                        outcome: Some(create_response_response::Outcome::Error(error)),
                    });
                }
            }
        };

        let response_id = input.response_id.clone();
        let response = CreateResponseResponse {
            outcome: Some(create_response_response::Outcome::Stream(ResponseStream {
                stream_id: stream_id.clone(),
                response_id: response_id.clone(),
            })),
        };

        let ctx = ctx.clone();
        let state = self.state.clone();
        let model = self.model.clone();
        let job_id = stream_id.clone();
        let started = spawn_reply(self.packaged, async move {
            let (events, receiver) = mpsc::channel(8);
            let generate = async move {
                if let Err(error) = model.generate(input, &events).await {
                    let _ = events
                        .send(Event::ResponseFailed(Response {
                            id: response_id,
                            status: Status::Failed as i32,
                            error: Some(api_error("model_error", error.to_string())),
                            ..Default::default()
                        }))
                        .await;
                }
                Ok(())
            };
            let target = Dest::Peer(owner);
            let forward = forward_reply(&ctx, &target, &job_id, receiver);
            tokio::select! {
                _ = cancel.cancelled() => {}
                result = async { tokio::try_join!(generate, forward) } => {
                    if let Err(error) = result {
                        tracing::warn!(stream_id = %job_id, %error, "reply stream ended");
                    }
                }
            }
            state.lock().unwrap().replies.remove(&job_id);
        });
        if let Err(error) = started {
            self.state.lock().unwrap().replies.remove(&stream_id);
            return Err(error);
        }
        Ok(response)
    }

    async fn cancel_stream<C: Context>(
        &self,
        request: CancelStreamRequest,
        ctx: &C,
    ) -> ActorResult<CancelStreamResponse> {
        let owner = caller(ctx)?;
        let upload = {
            let state = self.state.lock().unwrap();
            if let Some((_, cancel)) = state
                .replies
                .get(&request.stream_id)
                .filter(|(caller, _)| *caller == owner)
            {
                let cancelled = !cancel.is_cancelled();
                cancel.cancel();
                return Ok(CancelStreamResponse { cancelled });
            }
            state.upload(&request.stream_id, &owner)
        };

        let cancelled = upload.is_some_and(|upload| upload.cancel());
        if cancelled {
            ctx.unregister_stream(&request.stream_id).await?;
        }
        Ok(CancelStreamResponse { cancelled })
    }

    async fn begin_upload<C: Context>(
        &self,
        request: BeginUploadRequest,
        ctx: &C,
    ) -> ActorResult<BeginUploadResponse> {
        let owner = caller(ctx)?;
        if request.filename.trim().is_empty()
            || request.media_type.trim().is_empty()
            || request.size_bytes > MAX_FILE_SIZE
            || FilePurpose::try_from(request.purpose).is_err()
        {
            return Ok(BeginUploadResponse {
                outcome: Some(begin_upload_response::Outcome::Error(api_error(
                    "invalid_file",
                    "a filename, media type, valid purpose and size up to 16 MiB are required",
                ))),
            });
        }
        let stream_id = Uuid::new_v4().to_string();
        let upload = Arc::new(Upload {
            owner,
            request,
            received: Mutex::new(UploadState::Receiving {
                bytes: Vec::new(),
                next_sequence: 1,
            }),
        });
        let receiver = upload.clone();
        ctx.register_stream(stream_id.clone(), move |chunk, sender| {
            let receiver = receiver.clone();
            Box::pin(async move { receiver.receive(chunk, &sender) })
        })
        .await?;
        self.state
            .lock()
            .unwrap()
            .uploads
            .insert(stream_id.clone(), upload);
        Ok(BeginUploadResponse {
            outcome: Some(begin_upload_response::Outcome::Stream(UploadStream {
                stream_id,
                chunk_size_bytes: CHUNK_SIZE as u32,
            })),
        })
    }

    async fn finish_upload<C: Context>(
        &self,
        request: FinishUploadRequest,
        ctx: &C,
    ) -> ActorResult<FinishUploadResponse> {
        let owner = caller(ctx)?;
        let stream_id = request.stream_id;
        let upload = self.state.lock().unwrap().upload(&stream_id, &owner);
        let Some(upload) = upload else {
            return Ok(FinishUploadResponse {
                outcome: Some(finish_upload_response::Outcome::Error(api_error(
                    "unknown_upload",
                    "the upload does not exist",
                ))),
            });
        };

        let outcome = match upload.finish(&self.state) {
            Ok(file_id) => finish_upload_response::Outcome::FileId(file_id),
            Err(error) if error.code == "upload_pending" => {
                return Ok(FinishUploadResponse {
                    outcome: Some(finish_upload_response::Outcome::Error(error)),
                });
            }
            Err(error) => finish_upload_response::Outcome::Error(error),
        };
        if let Err(error) = ctx.unregister_stream(&stream_id).await {
            tracing::debug!(%stream_id, %error, "upload stream was already unregistered");
        }
        Ok(FinishUploadResponse {
            outcome: Some(outcome),
        })
    }
}

impl State {
    fn upload(&self, stream_id: &str, owner: &ActrId) -> Option<Arc<Upload>> {
        self.uploads
            .get(stream_id)
            .filter(|upload| &upload.owner == owner)
            .cloned()
    }

    fn prepare(
        &mut self,
        owner: ActrId,
        request: CreateResponseRequest,
        compact_threshold: u64,
    ) -> Result<ModelInput, ApiError> {
        if request.receive_stream_id.trim().is_empty()
            || self.replies.contains_key(&request.receive_stream_id)
            || self.uploads.contains_key(&request.receive_stream_id)
        {
            return Err(api_error(
                "invalid_stream",
                "a fresh receive stream ID is required",
            ));
        }
        let user = request
            .input
            .iter()
            .rev()
            .find_map(|item| match &item.kind {
                Some(Kind::Message(message)) if message.role() == Role::User => Some(message),
                _ => None,
            })
            .ok_or_else(|| api_error("invalid_messages", "a user message is required"))?;
        let question = user
            .content
            .iter()
            .filter_map(|part| match &part.part {
                Some(Part::InputText(text)) => Some(text.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n");
        if question.trim().is_empty()
            && !user
                .content
                .iter()
                .any(|part| matches!(&part.part, Some(Part::InputFile(_) | Part::InputImage(_))))
        {
            return Err(api_error("empty_message", "enter text or attach a file"));
        }

        let mut files = Vec::new();
        let mut previous_pages = Vec::new();
        let mut seen_files = HashSet::new();
        let mut seen_pages = HashSet::new();
        for item in &request.input {
            match &item.kind {
                Some(Kind::Message(message)) if message.role() != Role::Unspecified => {
                    for part in &message.content {
                        let (file_id, image) = match &part.part {
                            Some(Part::InputImage(file)) => (&file.file_id, true),
                            Some(Part::InputFile(file)) => (&file.file_id, false),
                            None => return Err(api_error("invalid_part", "missing content part")),
                            _ => continue,
                        };
                        let (_, file) = self
                            .files
                            .get(file_id)
                            .filter(|(caller, _)| caller == &owner)
                            .ok_or_else(|| {
                                api_error("unknown_file", format!("unknown file {file_id}"))
                            })?;
                        if file.media_type.starts_with("image/") != image {
                            return Err(api_error(
                                "invalid_attachment",
                                "file type and attachment do not match",
                            ));
                        }
                        if seen_files.insert(file_id) {
                            files.push(file.clone());
                        }
                    }
                }
                Some(Kind::WebSearchCall(call)) => {
                    if let Some(Action::OpenPage(page)) = &call.action
                        && let Some(page_id) = &page.page_id
                        && seen_pages.insert(page_id)
                    {
                        let (_, known_page) = self
                            .pages
                            .get(page_id)
                            .filter(|(caller, _)| caller == &owner)
                            .ok_or_else(|| {
                                api_error("unknown_page", format!("unknown page {page_id}"))
                            })?;
                        previous_pages.push(known_page.clone());
                    }
                }
                Some(Kind::Reasoning(_)) => {}
                Some(Kind::Compaction(compaction)) => {
                    if item.status() != Status::Completed || compaction.context.is_empty() {
                        return Err(api_error(
                            "invalid_compaction",
                            "a completed compaction item with context is required",
                        ));
                    }
                }
                _ => {
                    return Err(api_error(
                        "invalid_input",
                        "missing item kind or message role",
                    ));
                }
            }
        }

        let user_context = user.user_context.clone();
        let prefix = request
            .input
            .last()
            .and_then(|item| match (&item.kind, item.status()) {
                (Some(Kind::Message(message)), Status::Incomplete)
                    if message.role() == Role::Assistant =>
                {
                    Some(message)
                }
                _ => None,
            })
            .map(|assistant| {
                assistant
                    .content
                    .iter()
                    .filter_map(|part| match &part.part {
                        Some(Part::OutputText(text)) => Some(text.text.as_str()),
                        _ => None,
                    })
                    .collect::<String>()
            })
            .unwrap_or_default();
        let opened_page = if request.tools.contains(&(Tool::ReadWebPage as i32)) {
            detect_url(&question).map(|url| {
                let page_id = Uuid::new_v4().to_string();
                let page = Arc::new(Page::new(OpenPageAction {
                    url,
                    page_id: Some(page_id.clone()),
                    title: None,
                }));
                self.pages.insert(page_id, (owner, page.clone()));
                page
            })
        } else {
            None
        };
        Ok(ModelInput {
            response_id: Uuid::new_v4().to_string(),
            compact_input_count: compact_input_count(&request, compact_threshold),
            input: request.input,
            question,
            prefix,
            user_context,
            instructions: request.instructions,
            files,
            previous_pages,
            opened_page,
            reasoning: request.reasoning.is_some_and(|options| {
                matches!(
                    options.effort(),
                    ReasoningEffort::Low | ReasoningEffort::Medium | ReasoningEffort::High
                )
            }),
            web_search: request.tools.contains(&(Tool::WebSearch as i32)),
            generate_title: request.generate_title,
        })
    }
}

fn compact_input_count(request: &CreateResponseRequest, default_threshold: u64) -> usize {
    let Some(options) = &request.context_management else {
        return 0;
    };
    // Estimate the retained context before model-specific prompt rendering.
    let input_bytes = request
        .input
        .iter()
        .map(Message::encoded_len)
        .sum::<usize>()
        + request.instructions.as_ref().map_or(0, String::len);
    let threshold = options.compact_threshold.unwrap_or(default_threshold);
    if (input_bytes.div_ceil(4) as u64) < threshold {
        return 0;
    }

    // Keep the latest user message and the preceding turn as original items.
    let mut turns = request
        .input
        .iter()
        .enumerate()
        .rev()
        .filter_map(|(index, item)| {
            matches!(&item.kind, Some(Kind::Message(message)) if message.role() == Role::User)
                .then_some(index)
        });
    let retained_start = turns.nth(1);
    match (retained_start, turns.next()) {
        (Some(start), Some(_)) => start,
        _ => 0,
    }
}

impl Upload {
    fn receive(&self, chunk: DataChunk, sender: &ActrId) -> ActorResult<()> {
        if sender != &self.owner {
            return Err(ActrError::PermissionDenied("upload owner mismatch".into()));
        }
        {
            let mut state = self.received.lock().unwrap();
            let UploadState::Receiving {
                bytes,
                next_sequence,
            } = &mut *state
            else {
                return Ok(());
            };
            let remaining = self.request.size_bytes as usize - bytes.len();
            if remaining == 0
                || chunk.sequence != *next_sequence
                || chunk.payload.len() != remaining.min(CHUNK_SIZE)
            {
                *state = UploadState::Failed(api_error(
                    "invalid_chunk",
                    "file chunk has the wrong sequence or byte count",
                ));
            } else {
                bytes.extend_from_slice(&chunk.payload);
                *next_sequence += 1;
            }
        }
        Ok(())
    }

    fn cancel(&self) -> bool {
        let mut state = self.received.lock().unwrap();
        if !matches!(*state, UploadState::Receiving { .. }) {
            return false;
        }
        *state = UploadState::Failed(api_error("cancelled", "the upload was cancelled"));
        true
    }

    fn finish(&self, files: &Mutex<State>) -> Result<String, ApiError> {
        let mut state = self.received.lock().unwrap();
        match &mut *state {
            UploadState::Finished(id) => Ok(id.clone()),
            UploadState::Failed(error) => Err(error.clone()),
            UploadState::Receiving { bytes, .. }
                if bytes.len() as u64 == self.request.size_bytes =>
            {
                let file_id = Uuid::new_v4().to_string();
                let file = File {
                    id: file_id.clone(),
                    filename: self.request.filename.clone(),
                    media_type: self.request.media_type.clone(),
                    data: std::mem::take(bytes).into(),
                };
                files
                    .lock()
                    .unwrap()
                    .files
                    .insert(file_id.clone(), (self.owner.clone(), file));
                *state = UploadState::Finished(file_id.clone());
                Ok(file_id)
            }
            UploadState::Receiving { .. } => Err(api_error(
                "upload_pending",
                "file chunks are still in flight",
            )),
        }
    }
}

fn spawn_reply(
    packaged: bool,
    future: impl std::future::Future<Output = ()> + Send + 'static,
) -> ActorResult<()> {
    #[cfg(feature = "cdylib")]
    if packaged {
        return actr_framework::guest::dynclib::spawn(future);
    }
    #[cfg(not(feature = "cdylib"))]
    let _ = packaged;
    tokio::spawn(future);
    Ok(())
}

async fn forward_reply<C: Context>(
    ctx: &C,
    target: &Dest,
    stream_id: &str,
    mut events: mpsc::Receiver<Event>,
) -> ActorResult<()> {
    let mut sequence = 1;
    while let Some(event) = events.recv().await {
        let terminal = matches!(
            event,
            Event::ResponseCompleted(_) | Event::ResponseIncomplete(_) | Event::ResponseFailed(_)
        );
        ctx.send_data_chunk(
            target,
            DataChunk {
                stream_id: stream_id.to_string(),
                sequence,
                payload: ResponseStreamFrame { event: Some(event) }
                    .encode_to_vec()
                    .into(),
                ..Default::default()
            },
            PayloadType::StreamReliable,
        )
        .await?;
        if terminal {
            return Ok(());
        }
        sequence += 1;
    }
    Err(ActrError::Unavailable(
        "model stream ended without a final event".into(),
    ))
}

fn caller(ctx: &impl Context) -> ActorResult<ActrId> {
    ctx.caller_id()
        .cloned()
        .ok_or_else(|| ActrError::PermissionDenied("a remote caller is required".into()))
}

fn detect_url(text: &str) -> Option<String> {
    text.split_whitespace()
        .filter_map(|part| url::Url::parse(part.trim_end_matches(['.', ',', ')'])).ok())
        .find(|url| matches!(url.scheme(), "http" | "https") && url.has_host())
        .map(String::from)
}

fn api_error(code: &str, message: impl Into<String>) -> ApiError {
    ApiError {
        code: code.into(),
        message: message.into(),
    }
}
