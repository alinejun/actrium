# Actr Responses service

This example uses the [Responses request structure](https://developers.openai.com/api/reference/resources/responses/methods/create)
and [stream event structure](https://developers.openai.com/api/reference/resources/responses/streaming-events)
as the basis for [`responses.proto`](proto/responses.proto). The client sends
ordered input items. Reply events add output items and content parts, then
carry text, reasoning summaries and citations. The final event carries the
response status and accumulated output. Actr supplies the sequence number in
each data chunk.

The client and service run as separate Actr nodes over a loopback relay for
verification. The linked executable and native `.actr` package use the same
workload. It loads `[model]` and reads the configured API key environment
variable during `on_start`.

## Build and run the signed package

Run from this directory with a compatible Actr CLI and a Publisher signing key.
Use `ACTR_BIN` to select a local CLI build.

```sh
./pack-service.sh /path/to/package-key.json
./dist/service/start-service.sh --verify
./dist/service/start-service.sh
```

The bundle contains the signed `responses-service.actr`, its public
verification key, `actr.toml`, a local runner, and the start script. The script
starts a loopback signaling server and loads the signed package. It prompts for
the model key if `RESPONSES_MODEL_API_KEY` is absent in an interactive terminal.
The configured model handles generation and compaction. Requests with
`TOOL_WEB_SEARCH` enable the provider's `deepseek_web_search` tool with both
`type` and `name`. The service fetches public HTML or plain-text pages for link
reading. The live check compares the model's answer with search on and off
against a fresh public reference value.
Text attachments go into model context. The configured model must support the
Responses media types to interpret images and other binary documents.

For an existing Actr deployment, set signaling, issuer, and Realm in the
bundle configuration and start it with the Actr CLI.

```sh
RESPONSES_CONFIG="$PWD/dist/service/actr.toml" actr run --config "$PWD/dist/service/actr.toml"
```

To run the service as a linked workload in that environment, use
`cargo run --locked -p actr-responses-demo -- --serve CONFIG`. To verify the
linked workload locally against the real model, use `--verify-live CONFIG`.

## Protocol regression

From the Rust examples workspace:

```sh
cargo run --locked -p actr-responses-demo -- --verify
```

The check uploads a multi-chunk document and an image, receives a streamed
response, and passes the response's output items back as part of the next
request. It also checks file and page references in that turn, continuation
after cancellation, and the incomplete, failed and refusal results. The check
also triggers context compaction and resumes the conversation with its result.

To chat interactively:

```sh
cargo run --locked -p actr-responses-demo -- --interactive
```

- `:attach PATH` attaches a file to the next question
- `:thinking` and `:search` toggle reasoning summaries and search
- `:stop` stops the current answer, and `:continue` continues an incomplete answer
- `:retry` repeats the last request, and `:edit TEXT` edits the last question
- `:new` starts a new conversation, and `:quit` exits

The interactive client keeps context in memory and requests automatic
compaction. The service estimates input tokens and keeps the current question
and the previous turn intact. When it compacts older items, it returns a
compaction item through `output_item_done`. The client substitutes it for the
specified input prefix on the next request. The mock summarizes older text
using short excerpts.

The service retains files and page references for the lifetime of the node.
`FinishUpload` returns `upload_pending` while file chunks are in flight.
Retrying this RPC yields the same file ID once all chunks have arrived. The
mock reads text attachments and reports the byte count and media type for
other files.
