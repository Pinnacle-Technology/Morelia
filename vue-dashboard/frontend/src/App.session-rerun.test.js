import { createRenderer, ssrContextKey } from "vue";
import { afterEach, expect, it, vi } from "vitest";
import StartRunDialog from "./components/StartRunDialog.vue";
import TemplateDetailPage from "./pages/TemplateDetailPage.vue";
import { normalizeTemplate } from "./templates-api";

const endpoint = "/api/v1/session-templates/source-13";
const serverTemplate = {
  template_id: "source-13",
  reference: "session-templates/source.toml",
  name: "Current recording template",
  state: "ACTIVE",
  runnable: true,
  content: { device_flows: [] },
};
const renderer = createRenderer({
  createComment: () => ({}), insert() {}, remove() {}, parentNode: () => null, nextSibling: () => null,
});
const apps = [];
afterEach(() => {
  for (const app of apps.splice(0)) app.unmount();
  vi.unstubAllGlobals();
});

function openRunAndDetail(initialTemplate) {
  vi.stubGlobal("window", { addEventListener() {}, removeEventListener() {} });
  const fetch = vi.fn(async (url) => {
    let body;
    if (url === endpoint) body = serverTemplate;
    else if (url.endsWith("/assignment-plan")) body = { assignments: [], unresolved_requirements: [] };
    else if (url.includes("/session-template-sources/")) body = { toml: "# current source" };
    else if (url === "/api/v1/device-templates") body = [];
    else if (url === "/api/v1/experiments?include_archived=false") body = [];
    else if (url === "/api/v1/devices/pool") body = { devices: [] };
    else if (url === "/api/v1/filesystem/directories") body = { path: "C:/runs" };
    else if (url.startsWith("/api/v1/sessions/name-suggestion?")) body = { name: "Next run" };
    else throw new Error(`Unexpected request ${url}`);
    return { ok: true, json: async () => body };
  });
  vi.stubGlobal("fetch", fetch);
  function mount(component) {
    const app = renderer.createApp({ ...component, render: () => null }, {
      templateId: serverTemplate.template_id, initialTemplate,
    });
    apps.push(app);
    app.provide(ssrContextKey, {});
    return app.mount({}).$.setupState;
  }
  return { dialog: mount(StartRunDialog), detail: mount(TemplateDetailPage), fetch };
}

it.each([
  ["click-validated template", normalizeTemplate(serverTemplate), false],
  ["direct run link", null, true],
  ["handoff from another template", normalizeTemplate({ ...serverTemplate, template_id: "other" }), true],
])("loads the dialog and detail page with a %s", async (_, initialTemplate, needsLookup) => {
  const { dialog, detail, fetch } = openRunAndDetail(initialTemplate);
  await vi.waitFor(() => {
    expect(dialog.scanState).toBe("ready");
    expect(detail.templateToml).toBe("# current source");
  });
  expect(dialog.template.templateId).toBe(serverTemplate.template_id);
  expect(detail.template.templateId).toBe(serverTemplate.template_id);
  expect(fetch.mock.calls.some(([url]) => url === endpoint)).toBe(needsLookup);
});
