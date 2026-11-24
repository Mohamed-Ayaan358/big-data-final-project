import { StrictMode, lazy, Suspense } from "react";
import { createRoot } from "react-dom/client";
import { MotionConfig } from "motion/react";
import "./index.css";
import Landing from "./components/Landing";
import { usePath } from "./lib";

const Dashboard = lazy(() => import("./components/Dashboard"));

function App() {
  const path = usePath();
  const app = path === "/app" || path.startsWith("/app/");
  return (
    <MotionConfig reducedMotion="user">
      {app ? <Suspense fallback={null}><Dashboard /></Suspense> : <Landing />}
    </MotionConfig>
  );
}

createRoot(document.getElementById("root")!).render(<StrictMode><App /></StrictMode>);
