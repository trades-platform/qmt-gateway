import { StrictMode } from "react";
import { createRoot } from "react-dom/client";

import { App, bootstrap } from "./App";
import "./styles/tokens.css";
import "./styles/app.css";

bootstrap();

const rootEl = document.getElementById("root");
if (!rootEl) throw new Error("缺少 #root 挂载点");

createRoot(rootEl).render(
  <StrictMode>
    <App />
  </StrictMode>,
);
