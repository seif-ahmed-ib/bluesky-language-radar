# Collaboration
Public repository planned; Seif owns it, three collaborators receive Write access when invited. No direct pushes to main, including by the owner. Platform branch protection where supported; if unavailable, policy still applies and leader verifies compliance. Do not make public without academic permission and leader approval.

## Workflow
1. Update local main (`git switch main`, `git pull --ff-only`), then create or switch to your assigned feature branch.
2. Edit only assigned files. Open a PR for every change; do not force-push or overwrite another member's work. Coordinate shared-file changes with its owner.
3. Review `git status --short`, `git diff`, staged diff (`git diff --cached`), tracked files and any screenshots/exports for secrets and raw data. Stage only intended paths.
4. Commit messages: `feat(scope): description`, `fix(scope): ...`, `docs(scope): ...`, `test(scope): ...`. Keep author attribution intact.
5. PR includes goal, milestone, affected contracts, tested SHA, expected/actual results, sanitized evidence, risks, and limitations. Mark unrun tests NOT RUN. Seif reviews and alone merges after required approvals; resolve conflicts with file owners.

If a credential leaks: report to Seif immediately, revoke/rotate it, and coordinate history cleanup; deleting a file is not enough. Ignore rules do not protect already tracked files. Never commit NiFi conf/repositories, downloaded tools, real fallback, logs, private identifiers or passwords.

## Main branch governance
Server-side branch protection is currently unavailable; the API returned HTTP 403.
Keep sensitive material private regardless of repository visibility.
Direct pushes to main are prohibited for all members, including the owner.
Seif must review the PR diff, exact head SHA, test evidence and privacy checks before merging.
Any change to the reviewed head requires another review.
Compare main history with merged pull requests to detect unauthorized direct pushes.
These procedural controls do not technically prevent unauthorized pushes.
