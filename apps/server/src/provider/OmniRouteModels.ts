/**
 * Instances that set `OMNIROUTE_BASE_URL` send inference through OmniRoute, so their picker
 * offers what OmniRoute serves instead of everything the agent advertises.
 */
import type {
  ProviderDriverKind,
  ResolvedProviderInstanceEnvironment,
} from "@t3tools/contracts/providerInstance";
import type { ServerProvider, ServerProviderModel } from "@t3tools/contracts/server";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { createModelCapabilities } from "@t3tools/shared/model";
import * as Effect from "effect/Effect";

// Codex and Claude Code accept any ID, so they list their own family from the whole catalog.
const FAMILIES: Readonly<Record<string, RegExp>> = {
  codex: /^(?:gpt-\d|codex(?:-|$)|o\d(?:-|$))/iu,
  claudeAgent: /claude/iu,
};

const baseName = (id: string) => id.slice(id.lastIndexOf("/") + 1);
// `github/claude-sonnet-5.5` is the catalog's `claude-sonnet-5-5`.
const nativeKey = (id: string) =>
  baseName(id)
    .toLowerCase()
    .replaceAll(".", "-")
    .replace(/-\d{8}$/u, "");

/** The OmniRoute ID inside an ACP agent's own selector value (dsh, Hermes, omp). */
function routedId(slug: string): string | undefined {
  const dsh = /^\["omniroute","([^"]+)"\]$/u.exec(slug);
  if (dsh) return dsh[1];
  return /^(?:custom:omniroute:|omniroute\/)(.+)$/u.exec(slug)?.[1];
}

function familyModels(
  driver: ProviderDriverKind,
  family: RegExp,
  native: ReadonlyArray<ServerProviderModel>,
  catalogIds: ReadonlyArray<string>,
): ReadonlyArray<ServerProviderModel> {
  const byKey = new Map(native.map((model) => [nativeKey(model.slug), model]));
  const ids = catalogIds.filter((id) => family.test(baseName(id)));
  // The agent's default may not be routed; then take its next model that is.
  const preferred = [...native].sort((a, b) => Number(!!b.isDefault) - Number(!!a.isDefault));
  const defaultId =
    preferred.flatMap(
      (model) => ids.find((id) => nativeKey(id) === nativeKey(model.slug)) ?? [],
    )[0] ?? ids[0];
  return ids.map((slug) => {
    let capabilities = byKey.get(nativeKey(slug))?.capabilities ?? null;
    // Claude Code passes effort through for IDs it does not know, but no other control.
    if (capabilities && driver === "claudeAgent") {
      capabilities = createModelCapabilities({
        optionDescriptors: (capabilities.optionDescriptors ?? []).filter(
          (descriptor) => descriptor.id === "effort",
        ),
      });
    }
    return {
      slug,
      name: slug,
      isCustom: false,
      ...(slug === defaultId ? { isDefault: true } : {}),
      capabilities,
    };
  });
}

export function filterOmniRouteModels(
  driver: ProviderDriverKind,
  models: ReadonlyArray<ServerProviderModel>,
  catalogIds: ReadonlyArray<string>,
): ReadonlyArray<ServerProviderModel> {
  const advertised = models.filter((model) => !model.isCustom);
  const family = FAMILIES[driver];
  let routed: ReadonlyArray<ServerProviderModel>;
  if (family) {
    routed = familyModels(driver, family, advertised, catalogIds);
  } else {
    const served = new Set(catalogIds);
    // An agent that names its providers also lists direct backends, which skip OmniRoute.
    const tagged = advertised.filter((model) => routedId(model.slug) !== undefined);
    routed =
      tagged.length > 0
        ? tagged.filter((model) => served.has(routedId(model.slug)!))
        : advertised.filter((model) => served.has(model.slug));
  }
  // Nothing routable (an agent with no model choice) keeps its own list.
  if (routed.length === 0) return models;
  const listed = new Set(routed.map((model) => model.slug));
  return [...routed, ...models.filter((model) => model.isCustom && !listed.has(model.slug))];
}

async function fetchCatalogIds(url: URL, key: string | undefined, signal: AbortSignal) {
  const response = await fetch(url, {
    signal,
    // Never carry the credential to another host.
    redirect: "error",
    headers: key ? { Authorization: `Bearer ${key}` } : {},
  });
  if (!response.ok) {
    await response.body?.cancel();
    throw new Error(`OmniRoute model catalog returned ${response.status}`);
  }
  const body = (await response.json()) as { data?: ReadonlyArray<{ id?: unknown } | null> };
  return [...new Set((body.data ?? []).flatMap((row) => String(row?.id ?? "").trim() || []))];
}

/** `undefined` when the instance does not opt in. */
export const makeOmniRouteSnapshotFilter = Effect.fn("makeOmniRouteSnapshotFilter")(function* (
  driver: ProviderDriverKind,
  environment: ResolvedProviderInstanceEnvironment,
) {
  const variable = (name: string) =>
    environment.find((entry) => entry.name === name)?.value.trim() || undefined;
  const baseUrl = variable("OMNIROUTE_BASE_URL");
  const url = baseUrl && URL.parse(`${baseUrl.replace(/\/+$/u, "")}/models?kind=chat`);
  if (!url) return undefined;
  const hostEnvironment = yield* HostProcess.Environment;
  const key =
    variable("OMNIROUTE_API_KEY") ?? (hostEnvironment.OMNIROUTE_API_KEY?.trim() || undefined);

  let lastGood: ReadonlyArray<string> = [];
  const catalog = yield* Effect.tryPromise((signal) => fetchCatalogIds(url, key, signal)).pipe(
    Effect.timeout("10 seconds"),
    Effect.tap((ids) => Effect.sync(() => (lastGood = ids))),
    Effect.catch((error) =>
      Effect.logWarning("Could not read the OmniRoute model catalog", { error }).pipe(
        Effect.map(() => lastGood),
      ),
    ),
    Effect.cachedWithTTL("20 seconds"),
  );

  return (snapshot: ServerProvider): Effect.Effect<ServerProvider> =>
    !snapshot.enabled
      ? Effect.succeed(snapshot)
      : Effect.map(catalog, (ids) => ({
          ...snapshot,
          models: filterOmniRouteModels(driver, snapshot.models, ids),
          ...(snapshot.workspaceSnapshots
            ? {
                workspaceSnapshots: snapshot.workspaceSnapshots.map((workspace) =>
                  workspace.models
                    ? { ...workspace, models: filterOmniRouteModels(driver, workspace.models, ids) }
                    : workspace,
                ),
              }
            : {}),
        }));
});
