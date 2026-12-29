# Add a UI Page

Create the project with UI support:

```bash
arc new my-app --ui
```

The generated app serves Tera-rendered HTML at `/` and static files under `/public/*`.

## Add a page

Create `resources/views/about.html`:

```html
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>About {{ app_name }}</title>
  <link rel="stylesheet" href="/public/styles.css">
</head>
<body>
  <main>
    <p class="eyebrow">About</p>
    <h1>{{ app_name }}</h1>
    <p>This page is rendered by Tera.</p>
  </main>
</body>
</html>
```

Add a handler to `src/ui.rs`:

```rust
#[get("/about")]
pub async fn about() -> impl Responder {
    let template = include_str!("../resources/views/about.html");
    let mut context = Context::new();
    context.insert("app_name", env!("CARGO_PKG_NAME"));

    match Tera::one_off(template, &context, true) {
        Ok(html) => HttpResponse::Ok()
            .content_type("text/html; charset=utf-8")
            .body(html),
        Err(error) => HttpResponse::InternalServerError()
            .body(format!("template error: {error}")),
    }
}
```

Register it in `src/routes.rs`:

```rust
cfg.service(health)
    .service(crate::ui::home)
    .service(crate::ui::about)
    .service(actix_files::Files::new("/public", "public"));
```

Open <http://127.0.0.1:8080/about>.

## Current UI scope

The `--ui` starter provides Tera and static-file serving only. It does not generate forms, CSRF integration, authentication, Tailwind, Stimulus, Turbo, Vite, or the repository's admin screens.

The admin layout is the Workbench design: `public/styles.css` plus `public/workbench.js`, a dependency-free script loaded in `<head>`. On desktop widths the topbar button collapses the navigation rail to one-letter glyphs (each link keeps its full name for screen readers and as a tooltip) and remembers the choice in `localStorage` under `arc:rail`. The script also marks the rail link for the current page with `aria-current="page"`. Below 850px the rail stacks above the page and the toggle is hidden.

## The access denied page

When `RequireRoles` refuses a browser request, Arc answers with a 403 page in your public layout
(`layouts/public.html`). The layout needs a `content` block.

New applications can edit `resources/views/errors/403.html`. An application created earlier gets
Arc's built-in page. It already has this file, from `arc new`: first change its `href="/home"` to
`href="/"`, because generated applications serve their home page at `/`. Then, to use it, add the
file to `HOST_TEMPLATES` in `src/ui.rs`:

```rust
TemplateDef{name:TemplateName("errors/403.html"),source:include_str!("../resources/views/errors/403.html")},
```

The page has the same values as every page Arc renders (`app_name`, `current_identity`,
`csrf_token`), plus `title`. If it cannot be rendered, the log says why and the browser gets a plain
403 page. API clients get JSON; see
[What a refusal looks like](auth-plugins.md#what-a-refusal-looks-like).
