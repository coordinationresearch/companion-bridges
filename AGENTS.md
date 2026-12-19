# Agents

## Company brain

Coordination Research's brain (the `brain` command and skill, repo `coordinationresearch/brain`) holds the legal questions about Peer's bridges (matter 2 in `legal/matters.md`). Before a bridge adds a network or an outside service, run `brain area legal`, and file what changed with `brain file "<what>" --note "legal: <why it matters>"`.

## Reviews and merging

Merge a PR only with `prereview pr --merge` from the branch's checkout, with the Bash timeout at 600000. It reviews the PR's diff through Fleet's review picker, Codex on the ChatGPT subscription first and then the paid OpenAI API, posts the verdict on the PR, and merges on a pass. A P0 to P2 finding stops it: fix it and run it again, or answer it with `prereview answer <id> "<why it's wrong>"`. A PR gets two reviews. When no pool can review, it says why and merges. A push of `main` is reviewed the same way by the pre-push hook. Never run `gh pr merge` yourself, and never push with `--no-verify` (Owner, 2026-12-13).
