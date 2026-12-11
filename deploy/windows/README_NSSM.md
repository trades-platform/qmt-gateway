# Windows NSSM Deployment Guide (Standalone Single-Host)

1. Install Python 3.11+ and `uv`, then install `qmt-gateway` into `C:\qgw\gateway\.venv`:
   ```powershell
   uv sync
   ```
2. Place your gateway configuration at `C:\qgw\gateway\gateway.yaml` (start from `config\gateway.example.yaml`).
   Set `agent_listen.endpoints: ["tcp://127.0.0.1:7101"]` for local-only Agent access.
3. Run `install_gateway_service.ps1` in an elevated PowerShell prompt to register and start the `qmt-gateway` NSSM service.
4. The gateway uses the default Proactor event loop. Use `npipe://./pipe/<name>` for agents running on the same host.
5. Configure the QMT terminal to auto-start in an interactive desktop session and run `entry_template.py` pointing to `C:\qgw\agent\agent.json`.
