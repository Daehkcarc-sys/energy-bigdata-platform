// Regenerate docs/Annexe_installation.docx:  npm install docx@9 && node tools/md_to_docx.js docs/annexe_installation.md docs/Annexe_installation.docx
// Markdown (docs/annexe_installation.md) -> Word (.docx), A4, French deliverable.
// usage: node build_annex.js <input.md> <output.docx>
const fs = require("fs");
const {
  Document, Packer, Paragraph, TextRun, Table, TableRow, TableCell, WidthType, ShadingType,
  AlignmentType, HeadingLevel, LevelFormat, BorderStyle, Footer, Header, PageNumber,
} = require("docx");

const [, , input, output] = process.argv;
const lines = fs.readFileSync(input, "utf8").replace(/\r/g, "").split("\n");

const FONT = "Arial", MONO = "Courier New";
const ACCENT = "0B6E4F", ACCENT_LIGHT = "E3F1EC", CODE_BG = "F2F4F3", BORDER = "B7C9C1";
const CONTENT_W = 11906 - 2 * 1134; // A4 width minus 2 cm margins (DXA)

// ---------- inline: **bold**, `code`, [text](url) ----------
function runs(text, base = {}) {
  const out = [];
  const re = /(\*\*[^*]+\*\*|`[^`]+`|\[[^\]]+\]\([^)]+\))/g;
  let last = 0, m;
  while ((m = re.exec(text))) {
    if (m.index > last) out.push(new TextRun({ text: text.slice(last, m.index), ...base }));
    const t = m[0];
    if (t.startsWith("**")) out.push(new TextRun({ text: t.slice(2, -2), bold: true, ...base }));
    else if (t.startsWith("`")) out.push(new TextRun({ text: t.slice(1, -1), font: MONO, size: base.size ? base.size - 1 : 19, color: "1F4E3D", ...base, bold: base.bold }));
    else { const [, label, url] = t.match(/\[([^\]]+)\]\(([^)]+)\)/); out.push(new TextRun({ text: `${label} (${url})`, ...base })); }
    last = m.index + t.length;
  }
  if (last < text.length) out.push(new TextRun({ text: text.slice(last), ...base }));
  return out;
}

// ---------- tables ----------
const cellBorder = { style: BorderStyle.SINGLE, size: 4, color: BORDER };
const borders = { top: cellBorder, bottom: cellBorder, left: cellBorder, right: cellBorder };

function table(rows) {
  const cells = rows.map(r => r.replace(/^\||\|$/g, "").split("|").map(c => c.trim()));
  const header = cells[0], body = cells.slice(2);
  const n = header.length;
  // column widths proportional to content length (bounded), summing to the content width
  const weight = header.map((_, i) => {
    const longest = Math.max(...cells.filter((_, k) => k !== 1).map(r => (r[i] || "").replace(/[`*]/g, "").length));
    return Math.min(Math.max(longest, 8), 60);
  });
  const total = weight.reduce((a, b) => a + b, 0);
  const widths = weight.map(w => Math.floor((w / total) * CONTENT_W));
  widths[n - 1] += CONTENT_W - widths.reduce((a, b) => a + b, 0);

  const keep = body.length <= 12;
  const mkRow = (vals, isHeader, last = false) => new TableRow({
    tableHeader: isHeader,
    cantSplit: true,
    children: vals.map((v, i) => new TableCell({
      width: { size: widths[i], type: WidthType.DXA },
      borders,
      shading: isHeader ? { fill: ACCENT, type: ShadingType.CLEAR, color: "auto" } : undefined,
      margins: { top: 60, bottom: 60, left: 100, right: 100 },
      children: [new Paragraph({
        spacing: { before: 0, after: 0 }, keepNext: keep && !last,
        children: runs(v || "", isHeader ? { bold: true, color: "FFFFFF", size: 18 } : { size: 18 }),
      })],
    })),
  });
  return new Table({
    width: { size: CONTENT_W, type: WidthType.DXA },
    columnWidths: widths,
    rows: [mkRow(header, true), ...body.map((r, k) => mkRow(r, false, k === body.length - 1))],
  });
}

// ---------- block parser ----------
const children = [];
let i = 0, numberedInstance = 0, inNumbered = false;
const spacer = () => new Paragraph({ spacing: { before: 0, after: 120 }, children: [] });

// cover: first "# " title and the line after it
while (i < lines.length && !lines[i].startsWith("# ")) i++;
const title = lines[i].slice(2).trim(); i++;
while (i < lines.length && !lines[i].trim()) i++;
const subtitle = lines[i].trim(); i++;
children.push(new Paragraph({ heading: HeadingLevel.TITLE, children: [new TextRun(title)] }));
children.push(new Paragraph({
  spacing: { before: 0, after: 360 },
  border: { bottom: { style: BorderStyle.SINGLE, size: 8, color: ACCENT, space: 8 } },
  children: [new TextRun({ text: subtitle, color: "4A5B54", size: 22 })],
}));

while (i < lines.length) {
  const line = lines[i];
  if (!line.trim()) { inNumbered = false; i++; continue; }

  if (line.startsWith("## ")) {
    children.push(new Paragraph({ heading: HeadingLevel.HEADING_1, children: [new TextRun(line.slice(3).trim())] }));
    i++; continue;
  }
  if (line.startsWith("### ")) {
    children.push(new Paragraph({ heading: HeadingLevel.HEADING_2, children: [new TextRun(line.slice(4).trim())] }));
    i++; continue;
  }
  if (line.startsWith("```")) {
    const code = [];
    i++;
    while (i < lines.length && !lines[i].startsWith("```")) code.push(lines[i++]);
    i++;
    code.forEach((c, k) => children.push(new Paragraph({
      shading: { fill: CODE_BG, type: ShadingType.CLEAR, color: "auto" },
      spacing: { before: k === 0 ? 60 : 0, after: k === code.length - 1 ? 160 : 0 },
      indent: { left: 120, right: 120 },
      keepLines: true, keepNext: k < code.length - 1,
      children: [new TextRun({ text: c || " ", font: MONO, size: 15 })],
    })));
    continue;
  }
  if (line.startsWith("|")) {
    const rows = [];
    while (i < lines.length && lines[i].startsWith("|")) rows.push(lines[i++]);
    children.push(table(rows));
    children.push(spacer());
    continue;
  }
  // a list item may continue on following indented lines
  const takeItem = (first) => { let t = first; i++;
    while (i < lines.length && /^\s{2,}\S/.test(lines[i]) && !/^\s*[-*]\s/.test(lines[i])) t += " " + lines[i++].trim();
    return t; };
  const num = line.match(/^(\d+)\.\s+(.*)$/);
  if (num) {
    if (!inNumbered) { numberedInstance++; inNumbered = true; }
    children.push(new Paragraph({
      numbering: { reference: "steps", level: 0, instance: numberedInstance },
      spacing: { before: 0, after: 80 },
      children: runs(takeItem(num[2])),
    }));
    continue;
  }
  if (/^[-*]\s+/.test(line)) {
    children.push(new Paragraph({
      numbering: { reference: "bullets", level: 0 },
      spacing: { before: 0, after: 80 },
      children: runs(takeItem(line.replace(/^[-*]\s+/, ""))),
    }));
    continue;
  }
  // paragraph: merge consecutive text lines
  const para = [line.trim()];
  i++;
  while (i < lines.length && lines[i].trim() && !/^(#|\||```|[-*]\s|\d+\.\s)/.test(lines[i])) para.push(lines[i++].trim());
  const text = para.join(" ");
  children.push(new Paragraph({ spacing: { before: 0, after: 140 }, keepNext: /:\s*$/.test(text), children: runs(text) }));
}

// ---------- document ----------
const doc = new Document({
  creator: "Amine Essid, Maryem Jawedi, Lina Mansour, Mariem Bouaziz",
  title: "Annexe d'installation — Plateforme Big Data de suivi énergétique",
  styles: {
    default: { document: { run: { font: FONT, size: 21 }, paragraph: { spacing: { line: 276 } } } },
    paragraphStyles: [
      { id: "Title", name: "Title", basedOn: "Normal", next: "Normal",
        run: { font: FONT, size: 44, bold: true, color: ACCENT },
        paragraph: { spacing: { before: 0, after: 120 }, keepNext: true } },
      { id: "Heading1", name: "Heading 1", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { font: FONT, size: 28, bold: true, color: ACCENT },
        paragraph: { spacing: { before: 360, after: 140 }, keepNext: true, keepLines: true, outlineLevel: 0 } },
      { id: "Heading2", name: "Heading 2", basedOn: "Normal", next: "Normal", quickFormat: true,
        run: { font: FONT, size: 24, bold: true, color: "1F4E3D" },
        paragraph: { spacing: { before: 240, after: 100 }, keepNext: true, keepLines: true, outlineLevel: 1 } },
    ],
  },
  numbering: {
    config: [
      { reference: "bullets", levels: [{ level: 0, format: LevelFormat.BULLET, text: "•", alignment: AlignmentType.LEFT,
        style: { paragraph: { indent: { left: 540, hanging: 270 } } } }] },
      { reference: "steps", levels: [{ level: 0, format: LevelFormat.DECIMAL, text: "%1.", alignment: AlignmentType.LEFT,
        style: { paragraph: { indent: { left: 540, hanging: 300 } } } }] },
    ],
  },
  sections: [{
    properties: { page: { size: { width: 11906, height: 16838 }, margin: { top: 1134, bottom: 1134, left: 1134, right: 1134 } } },
    headers: { default: new Header({ children: [new Paragraph({ alignment: AlignmentType.RIGHT,
      children: [new TextRun({ text: "Plateforme Big Data de suivi énergétique — Annexe d'installation", size: 16, color: "7A8C85" })] })] }) },
    footers: { default: new Footer({ children: [new Paragraph({ alignment: AlignmentType.CENTER,
      children: [new TextRun({ children: ["Page ", PageNumber.CURRENT, " / ", PageNumber.TOTAL_PAGES], size: 16, color: "7A8C85" })] })] }) },
    children,
  }],
});

Packer.toBuffer(doc).then(buf => { fs.writeFileSync(output, buf); console.log("wrote", output, buf.length, "bytes"); });
