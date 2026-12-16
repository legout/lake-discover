# Build and publish the documentation

The site uses Zensical and the locked `docs` dependency group. From a repository checkout:

```sh
uv run --locked --group docs zensical serve
```

Open the address printed by the server to preview changes. To build the static site into `site/`:

```sh
uv run --locked --group docs zensical build --clean --strict
```

## Publish on GitHub Pages

The workflow in `.github/workflows/docs.yml` builds pull requests and pushes to `main`, and deploys successful `main` builds with GitHub Actions. It also supports manual runs on `main`. To enable publication:

1. In GitHub, open **Settings → Pages** for the repository.
2. Under **Build and deployment**, select **GitHub Actions** as the source.
3. Commit and push the documentation and workflow to `main`, or run **Documentation** manually on `main` once they are present there.
4. Check the Actions run and its `github-pages` deployment. The expected address for this repository is [legout.github.io/lake-discover/](https://legout.github.io/lake-discover/).

The Pages setting and a successful deployment are required before the site is live. If the repository or owner changes, update `site_url` and `repo_url` in `zensical.toml`. Publish only documentation and synthetic examples, never real inventories, findings, or credentials.
