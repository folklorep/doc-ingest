# -*- coding: utf-8 -*-
"""解析层：文件 → 带页码的 Markdown → 切分器能吃的块。

这个文件里最值钱的不是"怎么读 PDF"，而是**错误怎么分类**。

    可重试（retryable=True）   ：磁盘抖了一下、文件被临时占用、解析超时
    不可重试（retryable=False）：扫描件没有文本层、PDF 加密、格式不支持

为什么必须分开？
    如果一律重试 3 次，一份扫描件会白白占用 worker 三次完整解析的时间，
    而且日志里会留下三条一模一样的失败 —— 真正的问题被噪音埋掉。
    "哪些错不该重试"比"我会重试"更能说明你想过生产环境。

第二个设计点：解析结果**落盘成中间产物**（data/work/{doc_id}.md）。
    这样"切分"这一阶段崩溃后，重启可以直接从 md 继续，不用重新解析 PDF。
    代价是磁盘上多一份文本，换来的是续跑粒度从"整个任务"细到"阶段"。
"""
from dataclasses import dataclass, field
from pathlib import Path
import re

from core import chunk_markdown

SUPPORTED = {".pdf", ".md", ".markdown", ".txt"}

# 一页正文超过这个长度就再切，避免出现"一页一整块"（块太大，检索会糊）
PART_CHARS = 600


# ============================================================ 错误分类
class IngestError(Exception):
    """所有解析错误的基类。retryable 决定 worker 要不要重试。"""

    code = "INGEST_ERROR"
    retryable = True

    def __init__(self, message: str = ""):
        super().__init__(message or self.code)
        self.message = message or self.code


class NoTextLayer(IngestError):
    """扫描件：页面上是图，没有文字层。重试一万次也还是没字。"""

    code = "NO_TEXT_LAYER"
    retryable = False


class EncryptedPdf(IngestError):
    code = "ENCRYPTED_PDF"
    retryable = False


class UnsupportedType(IngestError):
    code = "UNSUPPORTED_TYPE"
    retryable = False


class CorruptedFile(IngestError):
    """文件损坏 / 读到一半 IO 出错 —— 这种值得再试一次。"""

    code = "CORRUPTED_FILE"
    retryable = True


class ParseTimeout(IngestError):
    code = "PARSE_TIMEOUT"
    retryable = True


# ============================================================ 数据结构
@dataclass
class ParsedDoc:
    pages: list = field(default_factory=list)   # [(页码, 文本), ...]
    markdown: str = ""

    @property
    def page_count(self) -> int:
        return len(self.pages)

    @property
    def text_chars(self) -> int:
        return sum(len(t) for _, t in self.pages)


# ============================================================ 文本切段
def split_page_text(text: str, max_chars: int = PART_CHARS) -> list:
    """把一页正文切成若干段。

    先按空行分段（尊重自然段），再按行硬切（PDF 抽出来的文本经常没有空行），
    最后兜底按字数切 —— 三层保证不会出现一个几千字的巨块。
    """
    text = (text or "").strip()
    if not text:
        return []
    if len(text) <= max_chars:
        return [text]

    # 第 1 层：空行分段
    paras = [p.strip() for p in re.split(r"\n\s*\n", text) if p.strip()]

    # 第 2 层：把段落贪心拼到不超过 max_chars
    parts, buf = [], ""
    for p in paras:
        if not buf:
            buf = p
        elif len(buf) + len(p) + 2 <= max_chars:
            buf += "\n\n" + p
        else:
            parts.append(buf)
            buf = p
    if buf:
        parts.append(buf)

    # 第 3 层：单段仍然超长 → 按行切；一行都没有就硬切
    out = []
    for p in parts:
        while len(p) > max_chars:
            cut = p.rfind("\n", 0, max_chars)
            if cut < max_chars // 2:
                cut = max_chars
            out.append(p[:cut].strip())
            p = p[cut:].strip()
        if p:
            out.append(p)
    return out


_PAGE_RE = re.compile(r"第\s*(\d+)\s*页")
# 行首的 "# "：PDF 里这是普通文字，但在 Markdown 里是标题
_HASH_LINE = re.compile(r"^\s*#{1,6}\s")
# 行首的 ```：Markdown 的代码块围栏
_FENCE_LINE = re.compile(r"^\s*```")
ZWSP = "\u200b"          # 零宽空格：肉眼不可见，但能打断正则匹配


def sanitize_lines(text: str) -> str:
    """把正文里"看起来像 Markdown 语法"的行压平。

    踩过的坑（两个都是实测出来的）：

    ① 行首 `#` —— PDF 抽出来的正文里本来就可能出现 `# 有！返回老朋友下标`
       （源文档里是标题，转成 PDF 后就是一行普通文字）。
       切分器会把它当**新标题**，于是页码从 heading 里丢了、块的归属也乱了。
       解决：行首加一个空格，`^#` 不再匹配，人眼看不出差别。

    ② 行首 ``` —— 切分器用一个布尔开关判断"是否在代码块里"，
       代码块内不认标题。PDF 文本里的围栏经常不成对（抽出来后丢了收尾那行），
       开关就永远卡在"代码模式"，后面的真标题全部被吞。
       实测症状：200 页的文档只切出 272 块，最大一块 **15216 字**。
       解决：行首插一个零宽空格，`^```` 不再匹配；下游分词也会忽略这个字符。
    """
    if not text:
        return text
    fixed = []
    for line in text.splitlines():
        if _FENCE_LINE.match(line):
            line = ZWSP + line.lstrip()
        elif _HASH_LINE.match(line):
            line = " " + line
        fixed.append(line)
    return "\n".join(fixed)


def pages_to_markdown(pages: list) -> str:
    """每一页 → 若干个 `## 第 N 页 · k` 小节。

    为什么要造这种"假标题"？
      切分器（chunker.chunk_markdown）是按 Markdown 标题封口的。
      给它每段造一个标题，等于告诉它"这里可以切"——
      既复用了现成的切分逻辑，又顺手把页码带进了每块的 heading 里。
      后面检索命中时，能直接告诉用户"在第 37 页"。
    """
    out = []
    for page_no, text in pages:
        for k, part in enumerate(split_page_text(text), start=1):
            out.append(f"## 第 {page_no} 页 · {k}\n{sanitize_lines(part)}\n")
    return "\n".join(out)


def page_of(heading: str, default=None):
    m = _PAGE_RE.search(heading or "")
    return int(m.group(1)) if m else default


# ============================================================ 默认解析器
class FileParser:
    """默认实现：PDF 走 PyMuPDF，md/txt 当纯文本。"""

    def parse(self, path: str | Path) -> ParsedDoc:
        p = Path(path)
        suffix = p.suffix.lower()
        if suffix not in SUPPORTED:
            raise UnsupportedType(f"不支持的格式：{suffix or '(无扩展名)'}")

        if suffix == ".pdf":
            pages = self._parse_pdf(p)
        else:
            pages = self._parse_text(p)

        if not pages or sum(len(t.strip()) for _, t in pages) < 50:
            # 少于 50 个字符基本就是扫描件/空文件，重试没有意义
            raise NoTextLayer("没有可提取的文本层（扫描件或空文档）")

        return ParsedDoc(pages=pages, markdown=pages_to_markdown(pages))

    # ------------------------------------------------------------ PDF
    def _parse_pdf(self, p: Path) -> list:
        try:
            import pymupdf
        except ImportError:                       # 老版本包名
            import fitz as pymupdf

        try:
            doc = pymupdf.open(str(p))
        except Exception as e:                    # 文件损坏
            raise CorruptedFile(f"PDF 打不开：{e}") from e

        try:
            if doc.needs_pass:
                raise EncryptedPdf("PDF 有密码，无法解析")
            pages = []
            for i, page in enumerate(doc, start=1):
                try:
                    text = page.get_text("text")
                except Exception as e:            # 单页读失败 → 可重试
                    raise CorruptedFile(f"第 {i} 页读取失败：{e}") from e
                if text and text.strip():
                    pages.append((i, text))
            return pages
        finally:
            doc.close()

    # ------------------------------------------------------------ md / txt
    def _parse_text(self, p: Path) -> list:
        try:
            raw = p.read_text(encoding="utf-8-sig")
        except UnicodeDecodeError:
            raw = p.read_text(encoding="utf-8", errors="replace")
        except OSError as e:
            raise CorruptedFile(f"读文件失败：{e}") from e
        if not raw.strip():
            return []
        # 纯文本没有页的概念，整体算第 1 页
        return [(1, raw)]

    # ------------------------------------------------------------ 切分
    def chunk(self, markdown: str, source: str) -> list:
        # The shared Markdown chunker merges short sections backwards. Each
        # synthetic page section must be an independent call, even for one line.
        chunks = []
        parts = re.split(r"(?m)(?=^## 第 [0-9]+ 页 · [0-9]+[ \t]*$)", markdown)
        for part in parts:
            if not part.strip():
                continue
            page = page_of(part.splitlines()[0], default=1)
            for c in _split_oversize(chunk_markdown(part, source=source)):
                c["index"] = len(chunks)
                c["page"] = page
                chunks.append(c)
        return chunks


# 切分器不会强行拆大块（怕破坏语义），入库侧补一刀：超过这个长度就再切
HARD_MAX_CHARS = 1500


def _split_oversize(chunks: list, hard_max: int = HARD_MAX_CHARS) -> list:
    """把超大的块按行切成 ~750 字的小块，页码和标题保持不变。

    为什么需要？
      切分器把"小于 100 字"的块并进前一块，合并是无上限的。
      一旦上游文本有异常（比如代码围栏丢了收尾行），就会合出上万字的巨块 ——
      这种块进索引基本等于没切。与其相信上游永远正常，不如在这里兜底。
    """
    out = []
    for c in chunks:
        if c.get("chars", 0) <= hard_max:
            out.append(c)
            continue
        pieces, buf = [], ""
        for line in c["text"].splitlines(True):
            if buf and len(buf) + len(line) > hard_max // 2:
                pieces.append(buf)
                buf = ""
            buf += line
        if buf:
            pieces.append(buf)
        for piece in pieces:
            d = dict(c)
            d["text"] = piece.strip()
            d["body"] = d["text"]
            d["chars"] = len(d["text"])
            out.append(d)
    return out
