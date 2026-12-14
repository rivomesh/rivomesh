package io.github.rivomesh.platform;

import io.github.rivomesh.cdc.AnalyticalConnectionV1;
import io.github.rivomesh.cdc.CatalogSnapshots;
import io.github.rivomesh.cdc.ReceiptMigrations;
import org.commonmark.Extension;
import org.commonmark.ext.gfm.tables.TablesExtension;
import org.commonmark.node.AbstractVisitor;
import org.commonmark.node.Code;
import org.commonmark.node.Heading;
import org.commonmark.node.Link;
import org.commonmark.node.Text;
import org.commonmark.parser.Parser;
import org.commonmark.renderer.html.HtmlRenderer;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.regex.Pattern;

final class OperationsManual {
    private static final Pattern MANUAL = Pattern.compile("/operations/(?:en|zh-CN)/[a-z0-9-]{1,64}\\.md");
    private static final Pattern CORE_GUIDE = Pattern.compile("(?:console-and-deployment|configuration-editor|connector-roadmap|"
            + "pipeline|security-audit|capture-recovery|failed-transactions|managed-validation|nonempty-target-preview|"
            + "release-inventory|messaging|account-management|node-registry|execution-lifecycle)\\.md");
    private static final Pattern RELATIVE_DOC = Pattern.compile("((?:[a-zA-Z0-9._-]+/)*[a-zA-Z0-9._-]+\\.md)(#.*)?");
    private static final List<Extension> EXTENSIONS = List.of(TablesExtension.create());
    private static final Parser PARSER = Parser.builder().extensions(EXTENSIONS).build();

    private OperationsManual() {}

    static boolean isMarkdownPath(String path) {
        return MANUAL.matcher(path).matches()
                && (CORE_GUIDE.matcher(path.substring(path.lastIndexOf('/') + 1)).matches()
                || AnalyticalConnectionV1.legacyOperatorManualPath(path) || CatalogSnapshots.legacyOperatorManualPath(path)
                || ReceiptMigrations.legacyOperatorManualPath(path));
    }

    static byte[] render(String path, byte[] markdown) {
        return render(path, markdown, "");
    }

    static byte[] render(String path, byte[] markdown, String routePrefix) {
        boolean chinese = path.startsWith("/operations/zh-CN/");
        String language = chinese ? "zh-CN" : "en";
        String title = chinese ? "运维指引" : "Operations guide";
        Path locale = Path.of("docs", language);
        var headings = new HashSet<String>();
        var renderer = HtmlRenderer.builder().extensions(EXTENSIONS).escapeHtml(true).sanitizeUrls(true)
                .attributeProviderFactory(context -> (node, tag, attributes) -> {
                    if (node instanceof Heading heading) {
                        String id = headingId(heading);
                        if (!id.isEmpty()) {
                            String unique = id;
                            for (int number = 1; !headings.add(unique); number++) unique = id + "-" + number;
                            attributes.put("id", unique);
                        }
                    }
                }).build();
        var document = PARSER.parse(new String(markdown, StandardCharsets.UTF_8));
        document.accept(new AbstractVisitor() {
            @Override
            public void visit(Link link) {
                var match = RELATIVE_DOC.matcher(link.getDestination());
                if (match.matches()) {
                    Path reference = locale.resolve(match.group(1)).normalize();
                    String fragment = match.group(2) == null ? "" : match.group(2);
                    if (reference.startsWith("docs")) {
                        String local = "/operations/" + reference.subpath(1, reference.getNameCount());
                        link.setDestination(isMarkdownPath(local) ? routePrefix + local.substring(0, local.length() - 3) + fragment
                                : "https://github.com/rivomesh/rivomesh/blob/HEAD/" + reference + fragment);
                    }
                }
                visitChildren(link);
            }
        });
        String html = """
                <!doctype html>
                <html lang="%s">
                <head>
                  <meta charset="utf-8">
                  <meta name="viewport" content="width=device-width, initial-scale=1">
                  <title>%s · RivoMesh</title>
                  <link rel="icon" href="/brand/favicon.svg">
                  <link rel="stylesheet" href="/app.css">
                  <script src="/theme.js" defer></script>
                </head>
                <body class="operations-manual">
                  <main>
                    <a href="/#operations">%s</a>
                    <button type="button" id="theme-toggle" class="quiet hidden" aria-label="%s">◐</button>
                    <article class="panel">%s</article>
                  </main>
                </body>
                </html>
                """.formatted(language, title, chinese ? "← 返回运维指引" : "← Back to operations guide",
                        chinese ? "切换主题" : "Toggle theme", renderer.render(document));
        return html.getBytes(StandardCharsets.UTF_8);
    }

    private static String headingId(Heading heading) {
        var inline = new StringBuilder();
        heading.accept(new AbstractVisitor() {
            @Override public void visit(Text text) { inline.append(text.getLiteral()); }
            @Override public void visit(Code code) { inline.append(code.getLiteral()); }
        });
        return inline.toString().toLowerCase(Locale.ROOT).strip()
                .replaceAll("[^\\p{L}\\p{N}\\p{M} _-]", "").replace(' ', '-');
    }
}
