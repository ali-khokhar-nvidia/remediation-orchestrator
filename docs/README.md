# Remediation Orchestrator docs

<a id="maestro-docs"></a>

GitHub Pages uses [Docusaurus 3.10](https://docusaurus.io/docs) during the
transition to Fern on `docs.nvidia.com`. Both renderers use the canonical
guides here and the same Helm and public API inputs. See
[Fern publishing](../.github/FERN.md) for private previews, validation, and
production activation. Pages stays enabled until the public documentation
launch is verified.

The published site contains reviewed product documentation. Review new pages,
static downloads, screenshots, and generated references before adding them.
The generated module reference and URL hosts must match `public-scope.json`.
Examples use shipped capabilities, generic identifiers, and placeholder
credentials. Keep deployment-specific procedures and private script references
outside this repository.

Separate documentation by audience:

- Product documentation covers module contracts, generic examples,
  authentication behavior, safety warnings, and supported deployment requirements.
- Internal operational documentation covers environment configuration, private
  integration contracts, deployment policy, approvals, and incident response.
- Internal engineering documentation covers classification evidence,
  compatibility blockers, and internal publication administration.

Keep internal procedures in the internal operations wiki. Internal pages should
link to shared product guides instead of duplicating them. Published product pages
are reviewed as whole files; keep every section suitable for public release. Exclusion from the current documentation release does not establish
that a guide is confidential. Review excluded guides separately before publishing
them. Use generic identifiers and placeholder credentials in all examples.

Add or edit documentation in `docs/`; the sidebar is built from that directory. For site styling or components, edit `src/`. Change `docusaurus.config.ts` only for site-wide configuration.
Append `?raw` when importing `.yml` as code-block text; normal Markdown file links remain downloadable.

Do not edit generated content under `docs/reference/api/`, `docs/reference/starlark/` or `docs/deployment/helm/`. The Helm pages, served from `/docs/deployment/helm/index`, come from the [canonical Helm guides](../helm/) listed in the [publication inventory](helm_docs.json); edit those guides instead.

Every Helm inventory entry must explicitly set `audience` to `operator` or
`developer`. Missing or unknown audiences fail generation.
Docusaurus keeps those pages; Fern exports operator pages and links references
to developer manuals back to their canonical GitHub source. Entries with
`audience: "operator"` appear in both renderers.

An inventory `page` is a route below `/docs/deployment/helm/`: one or more slash-separated kebab-case segments, such as `index` or `quick-start/local-k8s`. Inventory order sets each page's sidebar position; keep each group's pages together. Pages directly under `quick-start/`, `configuration/`, `operations/` and `reference/` appear in the Helm sidebar's Quick Start, Configuration, Operations and Reference categories, in that fixed set, each placed at the position of its first page; the generator omits a category with no pages. Helm pages turn off Docusaurus's previous and next links, because they are independent tasks rather than a reading sequence: connect them with explicit links where a reader needs the next task.

The Helm generator rewrites only real Markdown link destinations: code, raw
HTML, escaped text and link titles stay literal. The Fern export reuses that
parser and converts renderer-specific metadata and markup. Code blocks retain
their languages and contents. Source and edit links on Pages point back to the
canonical Helm files.

Use paths relative to the current guide for links within this repository.
This keeps the links usable when browsing the source.

The Helm generator maps published guides to site URLs. Other files, including
the application README, link to their GitHub source. Queries and fragments are
preserved. Links outside the application repository are rejected.

Application guides under `docs/docs/` must use default Docusaurus routes.
The generator does not read `slug` or `id` front matter.

Run the docs locally from the application root, the directory that contains `docs/`:

```sh
bazel run //docs:serve
```

Open <http://localhost:3000>. Before submitting, run `bazel build //docs:build` from the same directory.

To verify a Pages build with its canonical URL and a non-root path:

```sh
bazel build \
  --define=DOCS_SITE_URL=https://docs.example.com \
  --define=DOCS_BASE_URL=/preview/ \
  //docs:pages_build
```

Both builds generate the API, Starlark, and Helm pages and fail on broken links.
The Pages workflow reads the deployed site's URL and base path from the
repository's existing GitHub Pages settings. See
[Pages setup](../.github/PAGES.md)
for activation, access control, domain configuration, and release integration.

Module lifecycle and prerequisite metadata in `docs/internal/modulecatalog/metadata.json`
feeds both the module catalog and individual module notices in Pages and Fern.
Modules inherit Experimental unless that metadata declares an override.
`MODULES.md` is an inventory with lifecycle values. Keep
individual module sections out of that file. Summaries, prerequisites and setup
belong in the generated reference pages.

The `catalog_registrations` inventory in `docs/public-scope.json` reviews
configuration names and named families separately from callable module pages.
Update it when adding a registration to the catalog.

`prerequisites`, `guidance`, and `setup` contain MDX-safe Markdown shared by
both renderers. Put placeholders such as `{env:API_KEY}` in backtick code spans
or fenced code blocks. Escape literal braces (`\{` and `\}`) and angle
brackets (`&lt;` and `&gt;`) in prose; JSON strings need doubled backslashes.
Use closed fenced blocks instead of indented code. Escape a paragraph-leading
`import ` or `export ` when it is prose rather than a code example.

Keep prerequisites and setup scannable: short bullets and small code blocks.
List the services, credentials, tools, or configured modules a user must supply.
Link to dependent modules for their setup instead of repeating it. Leave runtime
internals and optional features to the detailed module documentation.

After changing registrations or metadata, regenerate the root catalog and run
the focused tests in addition to refreshing Fern below:

```sh
bazel run //docs/cmd/genstarlarkreference -- -catalog-only -out-catalog=MODULES.md
bazel test //modules:modules_test //docs/internal/modulecatalog/... //docs/internal/starlarkreference/... //docs/internal/fernreference/...
```

Refresh the committed Fern export after changing a guide, Helm manual, API, or module metadata:

```sh
bazel run //docs:sync
```

Run this command from this repository's checkout. It selects the public
Starlark generator and public API target explicitly, independently of reference
overrides used by consuming workspaces. Generated files under `fern/pages/`,
`fern/index.yml`, and `fern/apis/rest/openapi/` must not be edited directly.

For a Fern preview with NVIDIA branding, install the pinned Fern CLI, run
`fern login`, and start `fern docs dev --port 3001` from the application root.
Restart the preview after logging in and confirm `Applied global theme "nvidia"`
in its log. Unauthenticated previews use Fern's default branding. See
[Local theme preview](../.github/FERN.md#local-theme-preview) for the visual checks.
