import type { ReactNode } from "react";
import { NavLink } from "react-router-dom";

import { NAV } from "../nav";

/** 56px 图标轨，hover 展开 200px。 */
export function SideNav(): ReactNode {
  return (
    <nav className="sidenav" aria-label="主导航">
      {NAV.map((item) => (
        <NavLink
          key={item.path}
          to={item.path}
          className={({ isActive }) => `sidenav-item${isActive ? " active" : ""}`}
        >
          <span className="icon" aria-hidden="true">
            {item.icon}
          </span>
          <span>{item.label}</span>
        </NavLink>
      ))}
    </nav>
  );
}
