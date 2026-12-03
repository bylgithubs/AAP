# aap-cli

AAP command line client.

First-stage scope:

- remote management through `~/.aap/config.toml`
- browser login
- API Key import through `--api-key`
- `whoami`, `status`, and `logout`
- server discovery and compatibility check for the current AAP release
- `aap chat` for a temporary local browser chat with streamed Agent output; `/state` reads thread state and `/approve` resumes a pending tool approval
- `aap agent list` and `aap agent show <slug>` for inspecting agents visible to the logged-in user
- `aap kb upload` for knowledge base file uploads
- `aap agent eval` for running existing Langfuse dataset experiments with a logged-in remote