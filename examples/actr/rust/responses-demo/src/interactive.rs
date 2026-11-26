use std::io::{Write, stdout};
use std::path::Path;

use anyhow::Result;
use tokio::io::{AsyncBufReadExt, BufReader, Lines, Stdin};

use crate::client::{Answer, ResponsesClient, question, update_context};
use crate::generated::actrium_responses_v1::{
    ContentPart, ContextManagement, CreateResponseRequest, Item, ReasoningEffort, ReasoningOptions,
    Role, Status, Tool, content_part::Part, item::Kind, response_stream_frame::Event,
    web_search_call::Action,
};

pub(crate) async fn run(client: &ResponsesClient) -> Result<()> {
    println!("Responses chat with a mock model. Type :help for commands.");
    let mut input = BufReader::new(tokio::io::stdin()).lines();
    let mut pending = None;
    let mut history = Vec::<Item>::new();
    let mut attachments = Vec::<ContentPart>::new();
    let mut thinking = false;
    let mut search = false;
    let mut title = None;

    loop {
        print!("You> ");
        stdout().flush()?;
        let line = match pending.take() {
            Some(line) => Some(line),
            None => input.next_line().await?,
        };
        let Some(line) = line else { return Ok(()) };
        let command = line.trim();
        match command {
            "" => continue,
            ":quit" => return Ok(()),
            ":help" => {
                println!(
                    ":attach PATH, :thinking, :search, :edit TEXT, :retry, :stop, :continue, :new, :quit"
                );
                continue;
            }
            ":new" => {
                history.clear();
                attachments.clear();
                title = None;
                continue;
            }
            ":thinking" => {
                thinking = !thinking;
                println!("Thinking: {thinking}");
                continue;
            }
            ":search" => {
                search = !search;
                println!("Search: {search}");
                continue;
            }
            _ => {}
        }
        if let Some(path) = command.strip_prefix(":attach ") {
            match client.upload_path(Path::new(path.trim())).await {
                Ok(part) => {
                    attachments.push(part);
                    println!("Attached to the next question: {}", path.trim());
                }
                Err(error) => eprintln!("{error:#}"),
            }
            continue;
        }

        let mut items = history.clone();
        let text = !command.starts_with(':');
        if command == ":continue" {
            let incomplete = items.last().is_some_and(|item| {
                item.status() == Status::Incomplete
                    && matches!(&item.kind, Some(Kind::Message(msg)) if msg.role() == Role::Assistant)
            });
            if !incomplete {
                eprintln!("There is no incomplete answer to continue.");
                continue;
            }
        } else if command == ":retry" || command.starts_with(":edit ") {
            let Some(index) = items.iter().rposition(
                |item| matches!(&item.kind, Some(Kind::Message(msg)) if msg.role() == Role::User),
            ) else {
                eprintln!("There is no question to retry or edit.");
                continue;
            };
            items.truncate(index + 1);
            if let Some(edited) = command.strip_prefix(":edit ")
                && let Some(Kind::Message(message)) = &mut items[index].kind
            {
                message
                    .content
                    .retain(|part| !matches!(part.part, Some(Part::InputText(_))));
                message.content.push(ContentPart {
                    part: Some(Part::InputText(edited.trim().into())),
                });
            }
        } else if text {
            items.push(question(command, attachments.clone()));
        } else {
            eprintln!("Unknown command. Type :help.");
            continue;
        }

        let mut tools = vec![Tool::ReadWebPage as i32];
        if search {
            tools.push(Tool::WebSearch as i32);
        }
        let request = CreateResponseRequest {
            input: items.clone(),
            reasoning: thinking.then_some(ReasoningOptions {
                effort: ReasoningEffort::Low as i32,
            }),
            tools,
            generate_title: title.is_none(),
            context_management: Some(ContextManagement::default()),
            ..Default::default()
        };
        match read_answer(client, request, &mut input, &mut pending).await {
            Ok(mut answer) => {
                let (output, new_title) = if let Some(response) = answer.terminal.take() {
                    if let Some(error) = response.error {
                        eprintln!("{}: {}", error.code, error.message);
                        continue;
                    }
                    (response.output, response.title)
                } else {
                    (answer.partial_output(), None)
                };
                if let Err(error) = update_context(&mut items, output) {
                    eprintln!("{error:#}");
                    continue;
                }
                if let Some(new_title) = new_title {
                    println!("Title: {new_title}");
                    title = Some(new_title);
                }
                history = items;
                if text {
                    attachments.clear();
                }
            }
            Err(error) => eprintln!("{error:#}"),
        }
    }
}

async fn read_answer(
    client: &ResponsesClient,
    request: CreateResponseRequest,
    input: &mut Lines<BufReader<Stdin>>,
    pending: &mut Option<String>,
) -> Result<Answer> {
    let mut stream = client.start_reply(request).await?;
    let mut answer = Answer::new(&stream.response_id);
    let mut read_input = true;
    let result: Result<()> = async {
        loop {
            tokio::select! {
                event = stream.next() => {
                    let event = event?;
                    render(&event)?;
                    answer.apply(event)?;
                    if answer.terminal.is_some() {
                        return Ok(());
                    }
                }
                line = input.next_line(), if read_input && pending.is_none() => {
                    let command = line?;
                    match command.as_deref().map(str::trim) {
                        Some(":stop") | Some(":quit") => {
                            if command.as_deref().map(str::trim) == Some(":quit") {
                                *pending = command;
                            }
                            if client.cancel(&stream.id).await? {
                                println!("\nStopped.");
                                return Ok(());
                            }
                        }
                        Some(_) => *pending = command,
                        None => read_input = false,
                    }
                }
            }
        }
    }
    .await;
    if result.is_err() {
        let _ = client.cancel(&stream.id).await;
    }
    client.close_reply(&stream.id).await?;
    result?;
    Ok(answer)
}

fn render(event: &Event) -> Result<()> {
    match event {
        Event::OutputTextDelta(delta) | Event::RefusalDelta(delta) => {
            print!("{}", delta.delta);
            stdout().flush()?;
        }
        Event::ReasoningSummaryTextDelta(delta) => println!("Thinking: {}", delta.delta),
        Event::OutputTextAnnotationAdded(event) => {
            if let Some(annotation) = &event.annotation {
                println!("Source: {}", annotation.url);
            }
        }
        Event::OutputItemDone(event) => {
            match event.item.as_ref().and_then(|item| item.kind.as_ref()) {
                Some(Kind::Compaction(compaction)) => {
                    println!(
                        "Compacted {} earlier input items.",
                        compaction.replaced_input_count
                    );
                }
                Some(Kind::WebSearchCall(call)) => match &call.action {
                    Some(Action::Search(search)) => {
                        println!("Search returned {} sources.", search.sources.len());
                    }
                    Some(Action::OpenPage(page)) => println!("Page: {}", page.url),
                    _ => {}
                },
                _ => {}
            }
        }
        Event::ResponseCompleted(_) | Event::ResponseIncomplete(_) | Event::ResponseFailed(_) => {
            println!();
        }
        _ => {}
    }
    Ok(())
}
