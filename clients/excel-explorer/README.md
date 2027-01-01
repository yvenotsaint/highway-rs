# Highway Explorer (Windows Desktop & Excel Context Window)

Lightweight .NET 8 Windows Forms desktop app that pins beside Microsoft Excel (`Pin beside Excel` / Always-on-Top), browses all live Highway sources/instruments/fields from `hw-http-gateway`, and inserts `=hwGet("PATH","KEY")` directly into Excel's active cell on double-click or button click.

## Build & Run on Windows

1. Open an SSH tunnel to the computer that runs your gateway, here `highway-host`:
   ```powershell
   ssh -N -L 7400:127.0.0.1:7400 -L 7480:127.0.0.1:7480 -L 7490:127.0.0.1:7490 highway-host
   ```
2. Build & run:
   ```powershell
   cd highway-rs\clients\excel-explorer
   dotnet run -c Release
   ```
3. Double-click any field (e.g. `BID`, `OFFER`, `FUNDING_RATE`, `NEXT_FUNDING_TS`) to insert `=hwGet(...)` directly into the active cell in Excel.
