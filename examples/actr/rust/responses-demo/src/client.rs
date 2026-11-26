use std::path::Path;
use std::time::Duration;

use actr_framework::{Context, Dest};
use actr_hyper::ActrRef;
use actr_protocol::{ActrError, ActrId, DataChunk, PayloadType, RpcRequest};
use anyhow::{Context as _, Result, anyhow, bail, ensure};
use prost::Message;
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::generated::actrium_responses_v1::{
    ApiError, BeginUploadRequest, CancelStreamRequest, ContentPart, CreateResponseRequest,
    FilePurpose, FileReference, FinishUploadRequest, Item, Response, ResponseMessage,
    ResponseStreamFrame, Role, Status, UploadStream, begin_upload_response, content_part::Part,
    create_response_response, finish_upload_response, item::Kind, response_stream_frame::Event,
};

const CALL_TIMEOUT_MS: i64 = 20_000;
const RECEIVE_TIMEOUT: Duration = Duration::from_secs(60);

pub(crate) struct ResponsesClient {
    node: ActrRef,
    service: ActrId,
}

pub(crate) struct ReplyStream {
    pub(crate) id: String,
    pub(crate) response_id: String,
    receiver: mpsc::Receiver<DataChunk>,
    next_sequence: u64,
}

pub(crate) struct Answer {
    response_id: String,
    created: bool,
    pub(crate) output: Vec<Item>,
    pub(crate) terminal: Option<Response>,
    pub(crate) text_deltas: usize,
}

impl ResponsesClient {
    pub(crate) fn new(node: ActrRef, service: ActrId) -> Self {
        Self { node, service }
    }

    pub(crate) async fn call<R: RpcRequest>(&self, request: R) -> Result<R::Response> {
        self.node
            .call_remote(self.service.clone(), request, CALL_TIMEOUT_MS)
            .await
            .map_err(Into::into)
    }

    pub(crate) async fn start_reply(
        &self,
        mut request: CreateResponseRequest,
    ) -> Result<ReplyStream> {
        let id = Uuid::new_v4().to_string();
        request.receive_stream_id = id.clone();
        let (sender, receiver) = mpsc::channel(16);
        let expected = self.service.clone();
        let ctx = self.node.app_context().await;
        ctx.register_stream(id.clone(), move |chunk, peer| {
            let sender = sender.clone();
            let expected = expected.clone();
            Box::pin(async move {
                if peer != expected {
                    return Err(ActrError::PermissionDenied(
                        "unexpected reply sender".into(),
                    ));
                }
                sender
                    .send(chunk)
                    .await
                    .map_err(|_| ActrError::Unavailable("reply receiver closed".into()))
            })
        })
        .await?;

        let accepted = self
            .call(request)
            .await
            .and_then(|response| match response.outcome {
                Some(create_response_response::Outcome::Stream(stream))
                    if stream.stream_id == id && !stream.response_id.is_empty() =>
                {
                    Ok(stream.response_id)
                }
                Some(create_response_response::Outcome::Error(error)) => Err(api_failure(error)),
                _ => Err(anyhow!(
                    "Responses service did not bind the requested stream"
                )),
            });
        let response_id = match accepted {
            Ok(response_id) => response_id,
            Err(error) => {
                ctx.unregister_stream(&id).await?;
                return Err(error);
            }
        };
        Ok(ReplyStream {
            id,
            response_id,
            receiver,
            next_sequence: 1,
        })
    }

    pub(crate) async fn cancel(&self, stream_id: &str) -> Result<bool> {
        Ok(self
            .call(CancelStreamRequest {
                stream_id: stream_id.to_string(),
            })
            .await?
            .cancelled)
    }

    pub(crate) async fn close_reply(&self, stream_id: &str) -> Result<()> {
        self.node
            .app_context()
            .await
            .unregister_stream(stream_id)
            .await?;
        Ok(())
    }

    pub(crate) async fn answer(&self, request: CreateResponseRequest) -> Result<Answer> {
        let mut reply = self.start_reply(request).await?;
        let result = async {
            let mut answer = Answer::new(&reply.response_id);
            while answer.terminal.is_none() {
                answer.apply(reply.next().await?)?;
            }
            Ok(answer)
        }
        .await;
        if result.is_err() {
            let _ = self.cancel(&reply.id).await;
        }
        self.close_reply(&reply.id).await?;
        result
    }

    pub(crate) async fn begin_upload(&self, request: BeginUploadRequest) -> Result<UploadStream> {
        match self.call(request).await?.outcome {
            Some(begin_upload_response::Outcome::Stream(stream)) => Ok(stream),
            Some(begin_upload_response::Outcome::Error(error)) => Err(api_failure(error)),
            None => bail!("Responses service did not return an upload stream"),
        }
    }

    pub(crate) async fn send_upload(&self, stream: &UploadStream, bytes: &[u8]) -> Result<()> {
        let chunk_size = stream.chunk_size_bytes as usize;
        ensure!(
            chunk_size > 0,
            "Responses service returned an invalid chunk size"
        );
        let ctx = self.node.app_context().await;
        let target = Dest::Peer(self.service.clone());
        for (index, part) in bytes.chunks(chunk_size).enumerate() {
            ctx.send_data_chunk(
                &target,
                DataChunk {
                    stream_id: stream.stream_id.clone(),
                    sequence: index as u64 + 1,
                    payload: bytes::Bytes::copy_from_slice(part),
                    ..Default::default()
                },
                PayloadType::StreamReliable,
            )
            .await?;
        }
        Ok(())
    }

    pub(crate) async fn finish_upload(&self, stream_id: &str) -> Result<String> {
        tokio::time::timeout(Duration::from_secs(8), async {
            loop {
                match self
                    .call(FinishUploadRequest {
                        stream_id: stream_id.to_string(),
                    })
                    .await?
                    .outcome
                {
                    Some(finish_upload_response::Outcome::FileId(file_id)) => return Ok(file_id),
                    Some(finish_upload_response::Outcome::Error(error))
                        if error.code == "upload_pending" =>
                    {
                        tokio::time::sleep(Duration::from_millis(30)).await;
                    }
                    Some(finish_upload_response::Outcome::Error(error)) => {
                        return Err(api_failure(error));
                    }
                    None => bail!("Responses service did not return a file ID"),
                }
            }
        })
        .await
        .context("timed out waiting for the uploaded file")?
    }

    pub(crate) async fn upload(
        &self,
        filename: &str,
        media_type: &str,
        bytes: &[u8],
    ) -> Result<ContentPart> {
        let image = media_type.starts_with("image/");
        let purpose = match media_type {
            value if value.starts_with("image/") => FilePurpose::Unspecified,
            "application/pdf"
            | "application/msword"
            | "application/vnd.ms-powerpoint"
            | "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
            | "application/vnd.openxmlformats-officedocument.presentationml.presentation" => {
                FilePurpose::DocumentLayout
            }
            _ => FilePurpose::GeneralAttachment,
        };
        let stream = self
            .begin_upload(BeginUploadRequest {
                filename: filename.to_string(),
                media_type: media_type.to_string(),
                size_bytes: bytes.len() as u64,
                purpose: purpose as i32,
            })
            .await?;
        let result = async {
            self.send_upload(&stream, bytes).await?;
            self.finish_upload(&stream.stream_id).await
        }
        .await;
        if result.is_err() {
            let _ = self.cancel(&stream.stream_id).await;
        }
        let file = FileReference { file_id: result? };
        Ok(ContentPart {
            part: Some(if image {
                Part::InputImage(file)
            } else {
                Part::InputFile(file)
            }),
        })
    }

    pub(crate) async fn upload_path(&self, path: &Path) -> Result<ContentPart> {
        let filename = path
            .file_name()
            .and_then(|name| name.to_str())
            .context("a UTF-8 filename is required")?;
        let bytes = tokio::fs::read(path)
            .await
            .with_context(|| format!("read {}", path.display()))?;
        let media_type = match path.extension().and_then(|ext| ext.to_str()) {
            Some(ext) => match ext.to_ascii_lowercase().as_str() {
                "txt" | "md" | "csv" | "rs" => "text/plain",
                "png" => "image/png",
                "jpg" | "jpeg" => "image/jpeg",
                "gif" => "image/gif",
                "webp" => "image/webp",
                "pdf" => "application/pdf",
                "doc" => "application/msword",
                "docx" => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                "ppt" => "application/vnd.ms-powerpoint",
                "pptx" => {
                    "application/vnd.openxmlformats-officedocument.presentationml.presentation"
                }
                _ => "application/octet-stream",
            },
            None => "application/octet-stream",
        };
        self.upload(filename, media_type, &bytes).await
    }
}

impl ReplyStream {
    pub(crate) async fn next(&mut self) -> Result<Event> {
        let chunk = tokio::time::timeout(RECEIVE_TIMEOUT, self.receiver.recv())
            .await
            .context("timed out receiving a reply event")?
            .context("reply stream ended before its final event")?;
        ensure!(
            chunk.stream_id == self.id && chunk.sequence == self.next_sequence,
            "unexpected reply chunk ID or sequence"
        );
        self.next_sequence += 1;
        ResponseStreamFrame::decode(chunk.payload)?
            .event
            .context("reply frame has no event")
    }
}

impl Answer {
    pub(crate) fn new(response_id: &str) -> Self {
        Self {
            response_id: response_id.to_string(),
            created: false,
            output: vec![],
            terminal: None,
            text_deltas: 0,
        }
    }

    pub(crate) fn apply(&mut self, event: Event) -> Result<()> {
        ensure!(
            self.terminal.is_none() && (self.created || matches!(event, Event::ResponseCreated(_))),
            "event arrived outside an active response"
        );
        match event {
            Event::ResponseCreated(response) => {
                ensure!(
                    !self.created
                        && response.id == self.response_id
                        && response.status() == Status::InProgress
                        && response.output.is_empty(),
                    "unexpected initial response"
                );
                self.created = true;
            }
            Event::OutputItemAdded(event) => {
                let item = event.item.context("missing output item")?;
                ensure!(
                    event.output_index as usize == self.output.len() && !item.id.is_empty(),
                    "invalid output item position or ID"
                );
                self.output.push(item);
            }
            Event::ContentPartAdded(event) => {
                let content = self.content(event.output_index, &event.item_id)?;
                ensure!(
                    event.content_index as usize == content.len(),
                    "invalid content part position"
                );
                content.push(event.part.context("missing content part")?);
            }
            Event::OutputTextDelta(event) => {
                let Part::OutputText(text) =
                    self.part(event.output_index, &event.item_id, event.content_index)?
                else {
                    bail!("text delta refers to a different kind of part");
                };
                text.text.push_str(&event.delta);
                self.text_deltas += 1;
            }
            Event::RefusalDelta(event) => {
                let Part::Refusal(text) =
                    self.part(event.output_index, &event.item_id, event.content_index)?
                else {
                    bail!("refusal delta refers to a different kind of part");
                };
                text.push_str(&event.delta);
            }
            Event::OutputTextAnnotationAdded(event) => {
                let Part::OutputText(text) =
                    self.part(event.output_index, &event.item_id, event.content_index)?
                else {
                    bail!("annotation refers to a different kind of part");
                };
                let annotation = event.annotation.context("missing citation")?;
                ensure!(
                    event.annotation_index as usize == text.annotations.len()
                        && annotation.start_index <= annotation.end_index
                        && annotation.end_index as usize <= text.text.chars().count(),
                    "invalid citation position"
                );
                text.annotations.push(annotation);
            }
            Event::ReasoningSummaryTextDelta(event) => {
                let item = self.item(event.output_index, &event.item_id)?;
                let Some(Kind::Reasoning(reasoning)) = &mut item.kind else {
                    bail!("summary delta refers to a different kind of item");
                };
                let index = event.summary_index as usize;
                if index == reasoning.summary.len() {
                    reasoning.summary.push(String::new());
                }
                reasoning
                    .summary
                    .get_mut(index)
                    .context("invalid summary index")?
                    .push_str(&event.delta);
            }
            Event::ContentPartDone(event) => {
                let part = self.part(event.output_index, &event.item_id, event.content_index)?;
                ensure!(
                    Some(&*part) == event.part.as_ref().and_then(|part| part.part.as_ref()),
                    "final content part differs from the streamed deltas"
                );
            }
            Event::OutputItemDone(event) => {
                let completed = event.item.context("missing final item")?;
                let item = self.item(event.output_index, &completed.id)?;
                if matches!(item.kind, Some(Kind::Message(_) | Kind::Reasoning(_))) {
                    ensure!(
                        item.kind == completed.kind,
                        "final item differs from its streamed content"
                    );
                }
                *item = completed;
            }
            Event::ResponseCompleted(response) => self.finish(response, Status::Completed)?,
            Event::ResponseIncomplete(response) => self.finish(response, Status::Incomplete)?,
            Event::ResponseFailed(response) => self.finish(response, Status::Failed)?,
        }
        Ok(())
    }

    pub(crate) fn text(&self) -> String {
        output_text(&self.output)
    }

    pub(crate) fn partial_output(self) -> Vec<Item> {
        self.output
            .into_iter()
            .filter_map(|mut item| {
                if item.status() == Status::Completed {
                    return Some(item);
                }
                if !output_text(std::slice::from_ref(&item)).is_empty() {
                    item.status = Status::Incomplete as i32;
                    return Some(item);
                }
                None
            })
            .collect()
    }

    fn item(&mut self, index: u32, id: &str) -> Result<&mut Item> {
        self.output
            .get_mut(index as usize)
            .filter(|item| item.id == id)
            .context("event refers to an unknown output item")
    }

    fn content(&mut self, index: u32, id: &str) -> Result<&mut Vec<ContentPart>> {
        let Some(Kind::Message(message)) = &mut self.item(index, id)?.kind else {
            bail!("event does not refer to a message");
        };
        Ok(&mut message.content)
    }

    fn part(&mut self, index: u32, id: &str, content_index: u32) -> Result<&mut Part> {
        self.content(index, id)?
            .get_mut(content_index as usize)
            .and_then(|part| part.part.as_mut())
            .context("event refers to an unknown content part")
    }

    fn finish(&mut self, response: Response, status: Status) -> Result<()> {
        ensure!(
            response.id == self.response_id && response.status() == status,
            "unexpected final response"
        );
        if status != Status::Failed {
            ensure!(
                self.output == response.output,
                "streamed items differ from the final response"
            );
        }
        self.terminal = Some(response);
        Ok(())
    }
}

pub(crate) fn question(text: impl Into<String>, mut content: Vec<ContentPart>) -> Item {
    let text = text.into();
    if !text.is_empty() {
        content.push(ContentPart {
            part: Some(Part::InputText(text)),
        });
    }
    Item {
        kind: Some(Kind::Message(ResponseMessage {
            role: Role::User as i32,
            content,
            user_context: None,
        })),
        ..Default::default()
    }
}

pub(crate) fn update_context(input: &mut Vec<Item>, mut output: Vec<Item>) -> Result<()> {
    let latest_compaction =
        output
            .iter()
            .enumerate()
            .rev()
            .find_map(|(index, item)| match &item.kind {
                Some(Kind::Compaction(compaction)) => Some((index, item, compaction)),
                _ => None,
            });
    if let Some((index, item, compaction)) = latest_compaction {
        let count = compaction.replaced_input_count as usize;
        ensure!(
            item.status() == Status::Completed
                && !compaction.context.is_empty()
                && (1..=input.len()).contains(&count),
            "invalid compaction result"
        );
        input.splice(..count, [output.remove(index)]);
        output.retain(|item| !matches!(item.kind, Some(Kind::Compaction(_))));
    }
    input.extend(output);
    Ok(())
}

fn output_text(items: &[Item]) -> String {
    items
        .iter()
        .filter_map(|item| match &item.kind {
            Some(Kind::Message(message)) => Some(&message.content),
            _ => None,
        })
        .flatten()
        .filter_map(|part| match &part.part {
            Some(Part::OutputText(text)) => Some(text.text.as_str()),
            _ => None,
        })
        .collect()
}

fn api_failure(error: ApiError) -> anyhow::Error {
    anyhow!("{}: {}", error.code, error.message)
}
