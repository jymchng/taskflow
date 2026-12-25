import { lazy } from "react";
import { Route, Routes } from "react-router-dom";

import { AppShell } from "@/components/layout/AppShell";
import { DashboardPage } from "@/pages/DashboardPage";
import { NotFoundPage } from "@/pages/NotFoundPage";

// Route-level code splitting: the dashboard is the landing route and stays in
// the entry chunk so the first paint has no extra round trip. Every other page
// is a separate chunk fetched on navigation; the shell's <Suspense> boundary
// keeps the frame visible while it loads.
const SchedulesPage = lazy(() =>
  import("@/pages/SchedulesPage").then((module) => ({
    default: module.SchedulesPage,
  })),
);
const ScheduleNewPage = lazy(() =>
  import("@/pages/ScheduleNewPage").then((module) => ({
    default: module.ScheduleNewPage,
  })),
);
const ScheduleDetailPage = lazy(() =>
  import("@/pages/ScheduleDetailPage").then((module) => ({
    default: module.ScheduleDetailPage,
  })),
);
const RunsPage = lazy(() =>
  import("@/pages/RunsPage").then((module) => ({ default: module.RunsPage })),
);
const RunDetailPage = lazy(() =>
  import("@/pages/RunDetailPage").then((module) => ({
    default: module.RunDetailPage,
  })),
);
const WorkflowsPage = lazy(() =>
  import("@/pages/WorkflowsPage").then((module) => ({
    default: module.WorkflowsPage,
  })),
);
const WorkflowDetailPage = lazy(() =>
  import("@/pages/WorkflowDetailPage").then((module) => ({
    default: module.WorkflowDetailPage,
  })),
);
const SubmissionsPage = lazy(() =>
  import("@/pages/SubmissionsPage").then((module) => ({
    default: module.SubmissionsPage,
  })),
);
const SettingsPage = lazy(() =>
  import("@/pages/SettingsPage").then((module) => ({
    default: module.SettingsPage,
  })),
);

export function App() {
  return (
    <Routes>
      <Route element={<AppShell />}>
        <Route index element={<DashboardPage />} />
        <Route path="schedules" element={<SchedulesPage />} />
        <Route path="schedules/new" element={<ScheduleNewPage />} />
        <Route path="schedules/:id" element={<ScheduleDetailPage />} />
        <Route path="runs" element={<RunsPage />} />
        <Route path="runs/:id" element={<RunDetailPage />} />
        <Route path="workflows" element={<WorkflowsPage />} />
        <Route path="workflows/:id" element={<WorkflowDetailPage />} />
        <Route path="submissions" element={<SubmissionsPage />} />
        <Route path="settings" element={<SettingsPage />} />
        <Route path="*" element={<NotFoundPage />} />
      </Route>
    </Routes>
  );
}
