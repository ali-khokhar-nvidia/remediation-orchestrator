# GitHub Pages during the Fern transition

GitHub Pages remains active until the public documentation launch on
`docs.nvidia.com/remediation-orchestrator`. See [Fern publishing](FERN.md) for
authenticated staging and production activation.

The Documentation workflow builds the Docusaurus site, REST API reference, and
Starlark reference from the checked-out revision. It follows the repository's
existing CI event model: branch pushes, approved PR copies, merge groups, and
manual runs. It uploads a `github-pages` artifact for inspection. Only push or
manual runs on the default branch can deploy, after activation.

The site includes only reviewed documentation pages and static assets.
Generated module references also have to match `docs/public-scope.json` and the
source compliance classifications. The artifact audit checks references and URL
hosts in rendered prose, examples, and reference data before uploading the site.
New scope entries require a content review; automated checks cannot establish
whether an unfamiliar name or explanation is confidential.

## Maintainer setup

1. Enable GitHub Pages with **GitHub Actions** as its publishing source.
2. Choose the Pages visibility appropriate for the current preview. A private
   repository does not automatically make its Pages site private. For an
   access-restricted preview, configure private Pages access before activation;
   do not activate public hosting for evaluation-only content.
3. Configure the `github-pages` environment to allow deployments only from the
   default branch. Apply any required reviewer protection there.
4. Set the repository Actions variable `DOCS_PAGES_ENABLED=true`, then run the
   Documentation workflow on the default branch.

With activation off, builds still validate the site under the standard project
path `/remediation-orchestrator/`, and no Pages configuration is required. With
activation on, default-branch builds read the existing Pages configuration and
use its origin and base path. The workflow does not enable Pages or change its
visibility, domain, or DNS.

## Publishing transition

Preserve the configured Pages URL while Fern staging and NVIDIA domain routing
are prepared. The final `docs.nvidia.com` product path is served through Fern
and NVIDIA's routing; its setup is described in [Fern publishing](FERN.md).

After the approved public site is verified, disable `DOCS_PAGES_ENABLED` and
replace the existing Pages deployment with a pointer or unpublish it. Removing
the deployment job alone leaves the last published content accessible. Remove
the Pages workflow in a follow-up change after launch. Retain Docusaurus and
Docusynx build support until consuming workspaces have accepted replacements
for their internal documentation.

## Release integration

Pages publishes the default branch on push or manual dispatch after activation.
The Fern workflow separately selects and validates an approved release tag for
public production publishing. Both renderers use the same canonical guides and
public API inputs during the transition.

## Local verification

From the repository root:

```sh
bazelisk build //docs:build
bazelisk build \
  --define=DOCS_SITE_URL=https://docs.example.com \
  --define=DOCS_BASE_URL=/preview/ \
  //docs:pages_build
```

The first command writes `out/bin/docs/build`; the second writes
`out/bin/docs/pages`. Both run the reference generators and fail on broken links.
The workflow also checks rendered local links, downloads, and assets:

```sh
python3 .github/scripts/check_docs_links.py out/bin/docs/pages \
  --site-url=https://docs.example.com/preview/ --scope=docs/public-scope.json
```

Serve the second output with a static server mounted at `/preview/` to check its
navigation, search, downloads, and assets under a non-root path.

See [GitHub's Pages workflow documentation](https://docs.github.com/en/pages/getting-started-with-github-pages/using-custom-workflows-with-github-pages)
and [Pages access control](https://docs.github.com/en/enterprise-cloud@latest/pages/getting-started-with-github-pages/changing-the-visibility-of-your-github-pages-site)
for repository setup details.
