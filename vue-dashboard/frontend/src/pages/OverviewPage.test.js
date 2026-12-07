import { readFileSync } from "node:fs";
import { createSSRApp } from "vue";
import { renderToString } from "@vue/server-renderer";
import { describe, expect, it } from "vitest";
import OverviewPage from "./OverviewPage.vue";

const overviewSource = readFileSync(new URL("./OverviewPage.vue", import.meta.url), "utf8");
const appSource = readFileSync(new URL("../App.vue", import.meta.url), "utf8");

describe("overview recent incident history", () => {
  it("shows the matching session name for each incident regardless of catalog order", async () => {
    const view = {
      ...OverviewPage,
      setup(props, context) {
        const state = OverviewPage.setup(props, context);
        state.recentHistoryState.value = "live";
        state.recentIncidents.value = [42, 7, 99].map((session_id) => ({ incident_id: session_id, session_id }));
        return state;
      },
    };
    const html = await renderToString(createSSRApp(view, { sessions: [
      { id: "7", name: "Morning baseline", lifecycle: "Completed" },
      { id: "42", name: "Overnight recording", lifecycle: "Completed" },
    ] }));
    const labels = [...html.matchAll(/<button[^>]+class="overview-history-link"[^>]*>([^<]*)<\/button>/g)];
    expect(labels.map((match) => match[1].trim())).toEqual([
      "Overnight recording", "Morning baseline", "Session name unavailable",
    ]);
  });

  it("loads bounded global incident history instead of rendering the contract placeholder", () => {
    expect(overviewSource).toContain('import { loadIncidents } from "../history-api"');
    expect(overviewSource).toContain("loadIncidents({ pageSize: RECENT_INCIDENT_LIMIT })");
    expect(overviewSource).not.toContain(
      "Recent incidents and recoveries are unavailable until the live history contract is wired.",
    );
  });

  it("renders the defined incident summary columns and opens related history or sessions", () => {
    for (const heading of ["Time", "Session", "Stream", "Reason", "Outcome"]) {
      expect(overviewSource).toContain(`<th>${heading}</th>`);
    }
    expect(overviewSource).toContain('v-for="incident in recentIncidents"');
    expect(overviewSource).toContain("@click=\"$emit('open-session', String(incident.session_id))\"");
    expect(overviewSource).toContain("@click.stop=\"$emit('open-session', String(incident.session_id))\"");
    expect(overviewSource).toContain("@click=\"$emit('view-history')\"");
    expect(appSource).toContain('@view-history="changeTab(\'incidents\')"');
  });
});
