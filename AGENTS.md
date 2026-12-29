# Agent instructions

`master_plan.md` is the specification. Its rules (R, D, S, A, Q) are requirements.

## Rules

- Implement from the protocol specifications. Do not copy code from the official clients.
- Put each type in its own file. Do not add nested types.
- Do not run user code on a transport loop. Do not hold a lock across an `await`.
- The publish, confirm, deliver and settle paths must not allocate per message. The allocation tests check this.

## Formatting (mandatory)

After changing code, run this from the repository root:

```powershell
.\format.ps1
```

Then check that the solution builds without warnings:

```powershell
dotnet build AdaskoTheBeAsT.Hare.slnx --no-incremental
```
