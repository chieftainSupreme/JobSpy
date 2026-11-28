# AGENTS.md: read this first (Cursor, Grok, Claude Code)

This collector writes to the shared MotherDuck database `md:lighthouse`. The rules for every tool that touches it
live in the Lighthouse repo, not here:

1. Read `C:\Users\Ethan\claude_projects\lighthouse\AGENTS.md` before writing anything (schema ownership, raw-layer
   contract, handoffs). If it disagrees with this file, that file wins.
2. Check `C:\Users\Ethan\claude_projects\lighthouse\cursor_tasks\` for specs addressed to this collector, and the
   latest dated heading in `C:\Users\Ethan\claude_projects\lighthouse\HANDOFF.md` for current state.
3. This collector writes only the `jobspy` schema. Never create or change tables in `ats_raw`, `jobs_raw`,
   `jobs_core`, `jobs_extract`, `jobs_mart` or `main` (dbt and Claude Code own those).
4. When you finish a change, append what you changed and what is left open to the Lighthouse `HANDOFF.md` under a
   dated heading.

Never print, log, commit or ask for the `motherduck_token` or any API key.
