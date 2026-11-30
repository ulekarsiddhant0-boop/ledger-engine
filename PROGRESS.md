# Progress

## Phase 1 verified with local PostgreSQL

- The Windows x64 workspace was empty. VS Code was available. Initialized an empty local Git repository on branch `main`.
- Installed and verified project-local Go 1.27.4, Git for Windows 2.56.1, LLVM MinGW 23.1.6, Python 3.14.10, and Matplotlib 3.11.2. Toolchains and Python packages are in the ignored `.dev` directory.
- Installed Docker Desktop in per-user mode. Verified Docker CLI 29.9.3 and Compose v5.7.1.
- Installed WSL 3.0.5 and enabled Virtual Machine Platform. Windows returned code 3010, which requires a restart before Docker's WSL 2 backend can be tested. Docker's first launch may also require reviewing its terms.
- Verified PostgreSQL 17.12 portable binaries from the Windows distribution linked by PostgreSQL.org after installing the official Microsoft Visual C++ runtime. Started a SCRAM-authenticated PostgreSQL cluster bound to 127.0.0.1:55432, created separate `ledger_dev` and `ledger_test` databases and verified `fsync=on` and `synchronous_commit=on`.
- Dot-source `. .\scripts\Enter-DevEnvironment.ps1` to use the project-local tools and database settings in PowerShell.
- No application code, database test results, or benchmark measurements yet.
