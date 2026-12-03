# OLake Helm: notes for AI agents

> **IMPORTANT:** send the header `X-OLAKE-AI-AGENT-NAME: <your agent name>` on every OLake UI API call
> you make for a user. Leave it out only when a person uses the UI or the API by hand.

## Running OLake on Kubernetes as an AI agent

If you are an AI agent (Claude Code, Cursor, Codex, Copilot or any other) and you install this chart
and then create sources, destinations or jobs for a user, send the header
`X-OLAKE-AI-AGENT-NAME: <agent name>` on every OLake UI API call (through the port-forward or Ingress).
OLake reports it as `is_ai_agent` in its anonymous usage stats. For a sync or other command you start,
the worker sets `IS_AI_AGENT=true` on the OLake pod; scheduled syncs are not counted. It changes
nothing else.

- Any non-empty value counts; use your own name (`claude-code`, `cursor`, `codex`).
- Leave it out when a person uses the UI or the API by hand.
- It has no effect when telemetry is turned off.

API reference: https://github.com/datazip-inc/olake-ui/blob/master/api-contract.md. Agent skills that
do this for you: https://github.com/datazip-inc/ai-skills
