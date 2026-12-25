# Changelog

## Unreleased

- Networks can be turned off: `serve --off a,b` at start and `networks.off`
  while running sign their accounts out and keep the history. `untold: true`
  marks an account whose Network was not told.
- X reads say how `/home` lost its main script, and a failed query ID lookup
  is kept for 30 minutes, so a sweep reads `/home` once.
