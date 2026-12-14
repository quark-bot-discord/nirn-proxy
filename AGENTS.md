# Agent notes

## Standards

- CI time: every run ends within 3 minutes of its first job (the `Time budget` step). Do not weaken a check, raise a budget, add a retry or skip a test to pass; fix the cause.
- The image build only targets `linux/amd64`. No cluster node is arm64, and QEMU made the build 4 times slower.
