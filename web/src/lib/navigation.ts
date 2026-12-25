import {
  CalendarClock,
  History,
  LayoutDashboard,
  Plus,
  Send,
  Settings2,
  Workflow,
  type LucideIcon,
} from "lucide-react";

export interface NavItem {
  to: string;
  label: string;
  description: string;
  icon: LucideIcon;
  /** Match only the exact path (used for the index route). */
  end?: boolean;
}

/** Main console destinations, in sidebar order. */
export const primaryNav: NavItem[] = [
  {
    to: "/",
    label: "Overview",
    description: "Scheduler health, counters and recent activity",
    icon: LayoutDashboard,
    end: true,
  },
  {
    to: "/schedules",
    label: "Schedules",
    description: "Recurring and one-off schedules",
    icon: CalendarClock,
  },
  {
    to: "/runs",
    label: "Runs",
    description: "Executions and their outcomes",
    icon: History,
  },
  {
    to: "/workflows",
    label: "Workflows",
    description: "Workflow executions and their step graphs",
    icon: Workflow,
  },
  {
    to: "/submissions",
    label: "Submissions",
    description: "Submit tasks remotely and follow their status",
    icon: Send,
  },
];

/** Configuration and environment destinations. */
export const systemNav: NavItem[] = [
  {
    to: "/settings",
    label: "Settings",
    description: "Backend connection, theme and data location",
    icon: Settings2,
  },
];

/** Flat list for the command palette. */
export const commandItems: NavItem[] = [
  ...primaryNav,
  {
    to: "/schedules/new",
    label: "New schedule",
    description: "Create a cron, interval or one-off schedule",
    icon: Plus,
  },
  ...systemNav,
];
