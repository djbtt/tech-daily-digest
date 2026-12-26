# coding=utf-8
"""
AI 分析器模块

调用 AI 大模型对热点新闻进行深度分析
基于 LiteLLM 统一接口，支持 100+ AI 提供商
"""

import json
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, List, NamedTuple, Optional
from urllib.parse import urlparse

from trendradar.ai.client import AIClient
from trendradar.ai.prompt_loader import load_prompt_template
from trendradar.utils.url import canonicalize_dedup_url

SEEN_URLS_PATH = Path("state/seen_urls.json")
RSS_SUMMARY_MAX_CHARS = 300
MAX_RSS_CANDIDATES_PER_FEED = 12
FEED_CANDIDATE_CAPS = {"v2ex-create": 4, "hellogithub": 2}
DEPRIORITIZED_FEEDS = {"v2ex-create"}
MAX_OUTPUT_PER_SOURCE = {"radar": 1, "picks": 1, "more": 2}

# 双路分选（中文池 / 英文池）：中文来源集合 + 单路输出上限（合并后为 2/6/6）
CHINESE_FEEDS = {"appinn", "iplaysoft", "v2ex-create", "ruanyifeng", "hellogithub"}
DUAL_LANE_LIMITS = {"radar": 1, "picks": 3, "more": 3}


def load_seen_urls(path: Path = SEEN_URLS_PATH) -> Dict[str, str]:
    """读取已推送过的 URL 映射 {normalized_url: YYYY-MM-DD}，缺失或损坏时安全返回空字典。"""
    try:
        if not path.exists():
            return {}
        raw = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(raw, dict):
            normalized: Dict[str, str] = {}
            for k, v in raw.items():
                if not k:
                    continue
                canon = canonicalize_dedup_url(str(k))
                date_val = str(v).strip()
                if canon and (canon not in normalized or date_val > normalized[canon]):
                    normalized[canon] = date_val
            return normalized
    except Exception as e:
        print(f"[AI] 读取去重记录失败（忽略继续）: {e}")
    return {}


def _extract_domain(url: str) -> str:
    """提取用于卡片按钮展示的短域名（去掉 www.）。"""
    try:
        host = (urlparse(url).hostname or "").lower().strip()
        return host[4:] if host.startswith("www.") else host
    except Exception:
        return ""


def _extract_github_repo(url: str) -> str:
    """仅从标准 GitHub 仓库 URL 提取 owner/repo。"""
    try:
        parsed = urlparse(url)
        host = (parsed.hostname or "").lower()
        if host != "github.com":
            return ""
        parts = [p for p in parsed.path.split("/") if p]
        if len(parts) < 2:
            return ""
        owner, repo = parts[0], parts[1]
        if owner.lower() in {
            "topics", "explore", "trending", "features", "marketplace",
            "collections", "sponsors", "orgs", "settings", "about", "blog",
        }:
            return ""
        if repo.endswith(".git"):
            repo = repo[:-4]
        return f"{owner}/{repo}"
    except Exception:
        return ""


def _clean_plain(value: Any, max_len: int = 0) -> str:
    """清理模型文本里的多余空白、加粗星号与控制字符。"""
    if value is None:
        return ""
    text = str(value).replace("**", "").strip()
    text = re.sub(r"\s+", " ", text)
    if max_len > 0 and len(text) > max_len:
        text = text[: max_len - 1].rstrip() + "…"
    return text


def _coerce_analysis_text(value: Any) -> str:
    """将模型返回的分析字段归一化为文本，供报告和推送渲染。"""
    if value is None:
        return ""
    if isinstance(value, list):
        parts = []
        for item in value:
            if isinstance(item, str):
                parts.append(item)
            else:
                parts.append(json.dumps(item, ensure_ascii=False))
        return "\n".join(parts)
    if isinstance(value, str):
        return value
    return json.dumps(value, ensure_ascii=False)


@dataclass
class AIAnalysisResult:
    """AI 分析结果"""
    # 新版核心板块
    core_trends: str = ""                # 核心热点与舆情态势
    sentiment_controversy: str = ""      # 舆论风向与争议
    signals: str = ""                    # 异动与弱信号
    rss_insights: str = ""               # RSS 深度洞察
    search_insights: str = ""            # 联网搜索专题研判
    outlook_strategy: str = ""           # 研判与策略建议
    standalone_summaries: Dict[str, str] = field(default_factory=dict)  # 独立展示区概括 {源ID: 概括}

    # 新版双层结构化日报契约（由 Python 根据 rss_catalog 回填真实 URL/来源/时间）
    radar: List[Dict[str, Any]] = field(default_factory=list)
    picks: List[Dict[str, Any]] = field(default_factory=list)
    more: List[Dict[str, Any]] = field(default_factory=list)
    keywords: List[str] = field(default_factory=list)
    rss_skipped_seen: int = 0
    rss_source_names: List[str] = field(default_factory=list)

    # 基础元数据
    raw_response: str = ""               # 原始响应
    success: bool = False                # 是否成功
    skipped: bool = False                # 是否因无内容跳过（非失败）
    error: str = ""                      # 错误信息

    # 新闻数量统计
    total_news: int = 0                  # 总新闻数（热榜+RSS+联网搜索）
    analyzed_news: int = 0               # 实际分析的新闻数
    max_news_limit: int = 0              # 分析上限配置值
    hotlist_count: int = 0               # 热榜新闻数（总数）
    rss_count: int = 0                   # RSS 新闻数（总数）
    search_count: int = 0                # 联网搜索结果数（总数）
    hotlist_analyzed: int = 0            # 热榜实际分析数
    rss_analyzed: int = 0               # RSS 实际分析数
    search_analyzed: int = 0             # 联网搜索实际分析数
    standalone_analyzed: int = 0        # 独立展示区实际分析数
    ai_mode: str = ""                    # AI 分析使用的模式 (daily/current/incremental)
    include_rss: bool = True             # 是否启用 RSS 分析
    include_web_search: bool = True      # 是否启用联网搜索分析
    include_standalone: bool = False     # 是否启用独立展示区分析


class PreparedNewsContent(NamedTuple):
    news_content: str
    rss_content: str
    hotlist_total: int
    rss_total: int
    analyzed_count: int
    hotlist_analyzed: int
    rss_analyzed: int
    search_content: str = ""
    search_total: int = 0
    search_analyzed: int = 0
    rss_catalog: Dict[str, Dict[str, str]] = {}
    rss_skipped_seen: int = 0
    rss_source_names: List[str] = []


class AIAnalyzer:
    """AI 分析器"""

    def __init__(
        self,
        ai_config: Dict[str, Any],
        analysis_config: Dict[str, Any],
        get_time_func: Callable,
        debug: bool = False,
    ):
        """
        初始化 AI 分析器

        Args:
            ai_config: AI 模型配置（LiteLLM 格式）
            analysis_config: AI 分析功能配置（language, prompt_file 等）
            get_time_func: 获取当前时间的函数
            debug: 是否开启调试模式
        """
        self.ai_config = ai_config
        self.analysis_config = analysis_config
        self.get_time_func = get_time_func
        self.debug = debug

        # 创建 AI 客户端（基于 LiteLLM）
        self.client = AIClient(ai_config)

        # 验证配置
        valid, error = self.client.validate_config()
        if not valid:
            print(f"[AI] 配置警告: {error}")

        # 从分析配置获取功能参数
        self.max_news = analysis_config.get("MAX_NEWS_FOR_ANALYSIS", 50)
        self.include_rss = analysis_config.get("INCLUDE_RSS", True)
        self.include_web_search = analysis_config.get("INCLUDE_WEB_SEARCH", True)
        self.search_summary_max_chars = int(
            analysis_config.get("SEARCH_SUMMARY_MAX_CHARS", 300) or 300
        )
        self.include_rank_timeline = analysis_config.get("INCLUDE_RANK_TIMELINE", False)
        self.include_standalone = analysis_config.get("INCLUDE_STANDALONE", False)
        self.language = analysis_config.get("LANGUAGE", "Chinese")

        # 加载提示词模板
        self.system_prompt, self.user_prompt_template = load_prompt_template(
            analysis_config.get("PROMPT_FILE", "ai_analysis_prompt.txt"),
            label="AI",
        )

    def analyze(
        self,
        stats: List[Dict],
        rss_stats: Optional[List[Dict]] = None,
        report_mode: str = "daily",
        report_type: str = "当日汇总",
        platforms: Optional[List[str]] = None,
        keywords: Optional[List[str]] = None,
        standalone_data: Optional[Dict] = None,
        search_stats: Optional[List[Dict]] = None,
    ) -> AIAnalysisResult:
        """
        执行 AI 分析

        Args:
            stats: 热榜统计数据
            rss_stats: RSS 统计数据
            report_mode: 报告模式
            report_type: 报告类型
            platforms: 平台列表
            keywords: 关键词列表
            standalone_data: 独立展示区数据
            search_stats: 联网搜索统计数据

        Returns:
            AIAnalysisResult: 分析结果
        """
        
        # 打印配置信息方便调试
        model = self.ai_config.get("MODEL", "unknown")
        api_key = self.client.api_key or ""
        api_base = self.ai_config.get("API_BASE", "")
        masked_key = f"{api_key[:5]}******" if len(api_key) >= 5 else "******"
        model_display = model.replace("/", "/\u200b") if model else "unknown"

        print(f"[AI] 模型: {model_display}")
        print(f"[AI] Key : {masked_key}")

        if api_base:
            print(f"[AI] 接口: 存在自定义 API 端点")

        timeout = self.ai_config.get("TIMEOUT", 120)
        max_tokens = self.ai_config.get("MAX_TOKENS", 5000)
        print(f"[AI] 参数: timeout={timeout}, max_tokens={max_tokens}")

        if not self.client.api_key:
            return AIAnalysisResult(
                success=False,
                error="未配置 AI API Key，请在 config.yaml 或环境变量 AI_API_KEY 中设置"
            )

        # 准备新闻内容并获取统计数据
        prepared = self._prepare_news_content(stats, rss_stats, search_stats)
        total_news = prepared.hotlist_total + prepared.rss_total + prepared.search_total

        if not prepared.news_content and not prepared.rss_content and not prepared.search_content:
            return AIAnalysisResult(
                success=False,
                skipped=True,
                error="本轮无新增热点内容，跳过 AI 分析",
                total_news=total_news,
                hotlist_count=prepared.hotlist_total,
                rss_count=prepared.rss_total,
                search_count=prepared.search_total,
                analyzed_news=0,
                max_news_limit=self.max_news,
                include_rss=self.include_rss,
                include_web_search=self.include_web_search,
                include_standalone=self.include_standalone,
            )

        # 构建提示词
        current_time = self.get_time_func().strftime("%Y-%m-%d %H:%M:%S")

        # 提取关键词
        if not keywords:
            keywords = [s.get("word", "") for s in stats if s.get("word")] if stats else []
            if not keywords and search_stats:
                keywords = [s.get("word", "") for s in search_stats if s.get("word")]

        # 使用安全的字符串替换，避免模板中其他花括号（如 JSON 示例）被误解析
        # 注意：{rss_count} / {rss_content} 先保留，双路分选时按中文池 / 英文池分别填充
        lane_base_prompt = self.user_prompt_template
        lane_base_prompt = lane_base_prompt.replace("{report_mode}", report_mode)
        lane_base_prompt = lane_base_prompt.replace("{report_type}", report_type)
        lane_base_prompt = lane_base_prompt.replace("{current_time}", current_time)
        lane_base_prompt = lane_base_prompt.replace("{news_count}", str(prepared.hotlist_total))
        lane_base_prompt = lane_base_prompt.replace("{search_count}", str(prepared.search_total))
        lane_base_prompt = lane_base_prompt.replace("{platforms}", ", ".join(platforms) if platforms else "多平台")
        lane_base_prompt = lane_base_prompt.replace("{keywords}", ", ".join(keywords[:20]) if keywords else "无")
        lane_base_prompt = lane_base_prompt.replace("{news_content}", prepared.news_content)
        lane_base_prompt = lane_base_prompt.replace("{search_content}", prepared.search_content)
        lane_base_prompt = lane_base_prompt.replace("{language}", self.language)

        # 构建独立展示区内容
        standalone_content = ""
        standalone_count = 0
        if self.include_standalone and standalone_data:
            standalone_content, standalone_count = self._prepare_standalone_content(standalone_data)
        lane_base_prompt = lane_base_prompt.replace("{standalone_content}", standalone_content)

        # 单路提示词（整池 RSS）；双路分选时由各语言池的提示词覆盖
        user_prompt = self._build_lane_prompt(lane_base_prompt, prepared.rss_content, prepared.rss_total)

        if self.debug:
            print("\n" + "=" * 80)
            print("[AI 调试] 发送给 AI 的完整提示词")
            print("=" * 80)
            if self.system_prompt:
                print("\n--- System Prompt ---")
                print(self.system_prompt)
            print("\n--- User Prompt ---")
            print(user_prompt)
            print("=" * 80 + "\n")

        # 调用 AI API（使用 LiteLLM）
        try:
            # ---- 双路分选：中文池 / 英文池各自独立调用，再交错合并 ----
            zh_catalog = {
                k: v for k, v in prepared.rss_catalog.items()
                if (v.get("feed_id") or "").strip() in CHINESE_FEEDS
            }
            en_catalog = {
                k: v for k, v in prepared.rss_catalog.items()
                if (v.get("feed_id") or "").strip() not in CHINESE_FEEDS
            }
            dual_lane = bool(
                self.include_rss and prepared.rss_catalog and zh_catalog and en_catalog
            )

            if dual_lane:
                # 英文池
                en_prompt = self._build_lane_prompt(
                    lane_base_prompt, self._format_rss_lane(en_catalog), len(en_catalog)
                )
                print(f"[AI] 双路分选 - 英文池: {len(en_catalog)} 条")
                try:
                    en_res = self._run_single_ai_call(en_prompt)
                except Exception as lane_err:
                    en_res = AIAnalysisResult(
                        success=False,
                        error=f"{type(lane_err).__name__}: {lane_err}",
                    )
                if en_res.success:
                    self._hydrate_structured_items(en_res, en_catalog, tier_limits=DUAL_LANE_LIMITS)
                else:
                    print(f"[AI] 双路分选 - 英文池失败（忽略继续）: {en_res.error}")

                # 中文池
                zh_prompt = self._build_lane_prompt(
                    lane_base_prompt, self._format_rss_lane(zh_catalog), len(zh_catalog)
                )
                print(f"[AI] 双路分选 - 中文池: {len(zh_catalog)} 条")
                try:
                    zh_res = self._run_single_ai_call(zh_prompt)
                except Exception as lane_err:
                    zh_res = AIAnalysisResult(
                        success=False,
                        error=f"{type(lane_err).__name__}: {lane_err}",
                    )
                if zh_res.success:
                    self._hydrate_structured_items(zh_res, zh_catalog, tier_limits=DUAL_LANE_LIMITS)
                else:
                    print(f"[AI] 双路分选 - 中文池失败（忽略继续）: {zh_res.error}")

                # 两路全失败才判定为失败
                if not en_res.success and not zh_res.success:
                    return AIAnalysisResult(
                        success=False,
                        error=(
                            "双路分选全部失败 - 英文池: "
                            f"{en_res.error or '未知错误'}；中文池: {zh_res.error or '未知错误'}"
                        ),
                    )

                en_radar = en_res.radar if en_res.success else []
                en_picks = en_res.picks if en_res.success else []
                en_more = en_res.more if en_res.success else []
                zh_radar = zh_res.radar if zh_res.success else []
                zh_picks = zh_res.picks if zh_res.success else []
                zh_more = zh_res.more if zh_res.success else []

                result = AIAnalysisResult(success=True)
                used_urls: set[str] = set()
                result.radar = self._interleave_items(en_radar, zh_radar, 2, used_urls)
                result.picks = self._interleave_items(en_picks, zh_picks, 6, used_urls)
                result.more = self._interleave_items(en_more, zh_more, 6, used_urls)

                # 合并 keywords（最多 3 个，缺失时从合并后的标题回填）
                merged_keywords: List[str] = []
                for lane_res in (en_res, zh_res):
                    if not lane_res.success:
                        continue
                    for kw in lane_res.keywords:
                        k = _clean_plain(kw, 12)
                        if k and k not in merged_keywords:
                            merged_keywords.append(k)
                        if len(merged_keywords) >= 3:
                            break
                    if len(merged_keywords) >= 3:
                        break
                if not merged_keywords:
                    for item in (result.radar + result.picks)[:3]:
                        short = _clean_plain(item.get("title"), 10).rstrip("…")
                        if short:
                            merged_keywords.append(short)
                result.keywords = merged_keywords

                # 重建 core_trends / rss_insights（与单路回填后的格式保持一致）
                summary_parts: List[str] = []
                if result.radar:
                    summary_parts.append(
                        f"重大发布 {len(result.radar)} 条：" + "；".join(x["title"] for x in result.radar)
                    )
                if result.picks:
                    summary_parts.append(
                        f"好玩/能用 {len(result.picks)} 条：" + "；".join(x["title"] for x in result.picks[:3])
                    )
                result.core_trends = "。".join(summary_parts) if summary_parts else "今日无高价值更新"
                insight_lines: List[str] = []
                for idx, item in enumerate(result.picks, 1):
                    desc = " ".join(
                        p for p in [item.get("what_is_it", ""), item.get("how_to_play", "")] if p
                    )
                    insight_lines.append(f"{idx}. {item['title']}：{desc}")
                result.rss_insights = "\n".join(insight_lines)
                result.raw_response = "\n\n".join(
                    r.raw_response for r in (en_res, zh_res) if r.success and r.raw_response
                )

                print(
                    f"[AI] 双路合并完成: radar={len(result.radar)} picks={len(result.picks)} "
                    f"more={len(result.more)} (EN picks={len(en_picks)}, ZH picks={len(zh_picks)})"
                )
            else:
                result = self._run_single_ai_call(user_prompt)

            # 单路路径的 RSS 回填 / 清空（双路分选已在上面完成回填与合并）
            if not dual_lane:
                # 如果配置未启用 RSS 分析，强制清空 AI 返回的 RSS 洞察及双层结构
                if not self.include_rss:
                    result.rss_insights = ""
                    result.radar = []
                    result.picks = []
                    result.more = []
                    result.keywords = []
                elif result.success and prepared.rss_catalog:
                    self._hydrate_structured_items(result, prepared.rss_catalog)
                elif result.success and not prepared.rss_catalog:
                    result.radar = []
                    result.picks = []
                    result.more = []

            # 如果配置未启用联网搜索分析，强制清空 AI 返回的联网搜索研判
            if not self.include_web_search:
                result.search_insights = ""

            # 如果配置未启用 standalone 分析，强制清空
            if not self.include_standalone:
                result.standalone_summaries = {}

            # 填充统计数据
            result.total_news = total_news
            result.hotlist_count = prepared.hotlist_total
            result.rss_count = prepared.rss_total
            result.search_count = prepared.search_total
            result.analyzed_news = prepared.analyzed_count
            result.hotlist_analyzed = prepared.hotlist_analyzed
            result.rss_analyzed = prepared.rss_analyzed
            result.search_analyzed = prepared.search_analyzed
            result.standalone_analyzed = standalone_count
            result.max_news_limit = self.max_news
            result.include_rss = self.include_rss
            result.include_web_search = self.include_web_search
            result.include_standalone = self.include_standalone
            result.rss_skipped_seen = prepared.rss_skipped_seen
            result.rss_source_names = list(prepared.rss_source_names)
            return result
        except Exception as e:
            error_type = type(e).__name__
            error_msg = str(e)

            # 截断过长的错误消息
            if len(error_msg) > 200:
                error_msg = error_msg[:200] + "..."
            friendly_msg = f"AI 分析失败 ({error_type}): {error_msg}"

            return AIAnalysisResult(
                success=False,
                error=friendly_msg
            )

    def _prepare_news_content(
        self,
        stats: List[Dict],
        rss_stats: Optional[List[Dict]] = None,
        search_stats: Optional[List[Dict]] = None,
    ) -> PreparedNewsContent:
        news_lines = []
        rss_lines = []
        search_lines = []
        news_count = 0
        rss_count = 0
        search_count = 0

        # 计算总新闻数
        hotlist_total = sum(len(s.get("titles", [])) for s in stats) if stats else 0
        rss_total = sum(len(s.get("titles", [])) for s in rss_stats) if rss_stats else 0
        search_total = sum(len(s.get("titles", [])) for s in search_stats) if search_stats else 0

        # 热榜内容
        if stats:
            for stat in stats:
                word = stat.get("word", "")
                titles = stat.get("titles", [])
                if word and titles:
                    news_lines.append(f"\n**{word}** ({len(titles)}条)")
                    for t in titles:
                        if not isinstance(t, dict):
                            continue
                        title = t.get("title", "")
                        if not title:
                            continue

                        # 来源
                        source = t.get("source_name", t.get("source", ""))

                        # 构建行
                        if source:
                            line = f"- [{source}] {title}"
                        else:
                            line = f"- {title}"

                        # 始终显示简化格式：排名范围 + 时间范围 + 出现次数
                        ranks = t.get("ranks", [])
                        if ranks:
                            min_rank = min(ranks)
                            max_rank = max(ranks)
                            rank_str = f"{min_rank}" if min_rank == max_rank else f"{min_rank}-{max_rank}"
                        else:
                            rank_str = "-"

                        first_time = t.get("first_time", "")
                        last_time = t.get("last_time", "")
                        time_str = self._format_time_range(first_time, last_time)

                        appear_count = t.get("count", 1)

                        line += f" | 排名:{rank_str} | 时间:{time_str} | 出现:{appear_count}次"

                        # 开启完整时间线时，额外添加轨迹
                        if self.include_rank_timeline:
                            rank_timeline = t.get("rank_timeline", [])
                            timeline_str = self._format_rank_timeline(rank_timeline)
                            line += f" | 轨迹:{timeline_str}"

                        news_lines.append(line)

                        news_count += 1
                        if news_count >= self.max_news:
                            break
                if news_count >= self.max_news:
                    break

        # RSS 内容（仅在启用时构建）：过滤已推 URL、按 URL 去重、按来源分桶后轮询编排 R1..Rn、透传摘要
        rss_catalog: Dict[str, Dict[str, str]] = {}
        rss_skipped_seen = 0
        rss_source_names: List[str] = []
        seen_source_set: set[str] = set()
        seen_urls_hist = load_seen_urls()
        seen_urls_run: set[str] = set()
        rss_feed_counts: Dict[str, int] = {}
        rss_skipped_cap = 0
        if self.include_rss and rss_stats:
            remaining = self.max_news - news_count
            feed_buckets: Dict[str, List[Dict[str, str]]] = {}
            # 第一遍：收集候选并按来源分桶（各自应用候选上限），暂不编号
            for stat in rss_stats:
                if remaining <= 0:
                    break
                word = stat.get("word", "")
                titles = stat.get("titles", [])
                if word and titles:
                    for t in titles:
                        if not isinstance(t, dict):
                            continue
                        title = (t.get("title") or "").strip()
                        url = (t.get("url") or t.get("mobile_url") or "").strip()
                        if not title or not url:
                            continue
                        if not (url.startswith("http://") or url.startswith("https://")):
                            continue
                        canon_url = canonicalize_dedup_url(url)
                        if canon_url in seen_urls_run:
                            continue
                        if canon_url in seen_urls_hist:
                            rss_skipped_seen += 1
                            continue
                        source = (t.get("source_name") or t.get("feed_name") or "RSS").strip()
                        feed_id = (t.get("feed_id") or "").strip()
                        source_key = feed_id or source or "unknown"
                        feed_cap = FEED_CANDIDATE_CAPS.get(feed_id, MAX_RSS_CANDIDATES_PER_FEED)
                        if feed_cap > 0 and rss_feed_counts.get(source_key, 0) >= feed_cap:
                            rss_skipped_cap += 1
                            continue
                        seen_urls_run.add(canon_url)
                        rss_feed_counts[source_key] = rss_feed_counts.get(source_key, 0) + 1

                        time_display = (t.get("time_display") or "").strip()
                        summary_raw = (t.get("summary") or "").strip()
                        summary_clean = re.sub(r"\s+", " ", summary_raw)
                        if len(summary_clean) > RSS_SUMMARY_MAX_CHARS:
                            summary_clean = summary_clean[:RSS_SUMMARY_MAX_CHARS].rstrip() + "..."

                        feed_buckets.setdefault(source_key, []).append({
                            "title": title,
                            "url": url,
                            "source": source,
                            "feed_id": feed_id,
                            "time_display": time_display,
                            "summary": summary_clean,
                        })

            # 第二遍：优先来源交替出队（R1、R2、R3 来自不同源），降级来源整段追加到末尾
            priority_keys = [k for k in feed_buckets if k not in DEPRIORITIZED_FEEDS]
            deprioritized_keys = [k for k in feed_buckets if k in DEPRIORITIZED_FEEDS]
            ordered_items: List[Dict[str, str]] = []
            max_bucket_len = max((len(feed_buckets[k]) for k in priority_keys), default=0)
            for idx in range(max_bucket_len):
                for key in priority_keys:
                    bucket = feed_buckets[key]
                    if idx < len(bucket):
                        ordered_items.append(bucket[idx])
            for key in deprioritized_keys:
                ordered_items.extend(feed_buckets[key])

            for meta in ordered_items:
                if rss_count >= remaining:
                    break
                rss_count += 1
                item_id = f"R{rss_count}"
                source = meta["source"]

                if source and source not in seen_source_set:
                    seen_source_set.add(source)
                    rss_source_names.append(source)

                rss_catalog[item_id] = {
                    "item_id": item_id,
                    "raw_title": meta["title"],
                    "url": meta["url"],
                    "source": source,
                    "feed_id": meta["feed_id"],
                    "published": meta["time_display"],
                    "summary": meta["summary"],
                }

                line = f"- [{item_id}] [{source}] {meta['title']}" if source else f"- [{item_id}] {meta['title']}"
                if meta["time_display"]:
                    line += f" | {meta['time_display']}"
                rss_lines.append(line)
                if meta["summary"]:
                    rss_lines.append(f"  摘要：{meta['summary']}")

            if rss_skipped_seen:
                print(f"[AI] 历史去重：跳过 {rss_skipped_seen} 条已推送过的 RSS 条目")
            if rss_skipped_cap:
                print(f"[AI] 来源限流：跳过 {rss_skipped_cap} 条超额候选（默认上限 {MAX_RSS_CANDIDATES_PER_FEED}，覆盖 {FEED_CANDIDATE_CAPS}）")

        # 联网搜索内容（仅在启用时构建）
        if self.include_web_search and search_stats:
            remaining = max(0, self.max_news - news_count - rss_count)
            # 当热榜/RSS 占满 max_news 额度时，仍为联网搜索预留独立配额，避免搜索结果完全无法进入 AI 分析
            search_quota = max(
                remaining,
                min(search_total, max(20, self.max_news // 3)),
            )
            for stat in search_stats:
                if search_count >= search_quota:
                    break
                topic_name = stat.get("word") or stat.get("query") or stat.get("topic_id") or ""
                titles = stat.get("titles", [])
                if topic_name and titles:
                    search_lines.append(f"\n**{topic_name}** ({len(titles)}条)")
                    for t in titles:
                        if not isinstance(t, dict):
                            continue
                        title = t.get("title", "")
                        if not title:
                            continue

                        source = t.get("source_name", "")
                        if source:
                            line = f"- [{source}] {title}"
                        else:
                            line = f"- {title}"

                        time_display = t.get("time_display", "")
                        if time_display:
                            line += f" | {time_display}"

                        authority = t.get("authority", 0)
                        try:
                            authority_val = int(authority or 0)
                        except (TypeError, ValueError):
                            authority_val = 0
                        if authority_val >= 3:
                            line += " | 高权威"

                        search_lines.append(line)

                        raw_excerpt = (t.get("summary") or t.get("snippet") or "").strip()
                        if raw_excerpt:
                            excerpt = " ".join(raw_excerpt.split())
                            if self.search_summary_max_chars > 0 and len(excerpt) > self.search_summary_max_chars:
                                excerpt = excerpt[:self.search_summary_max_chars].rstrip() + "..."
                            search_lines.append(f"  摘要：{excerpt}")

                        search_count += 1
                        if search_count >= search_quota:
                            break

        news_content = "\n".join(news_lines) if news_lines else ""
        rss_content = "\n".join(rss_lines) if rss_lines else ""
        search_content = "\n".join(search_lines) if search_lines else ""
        total_count = news_count + rss_count + search_count

        return PreparedNewsContent(
            news_content=news_content,
            rss_content=rss_content,
            hotlist_total=hotlist_total,
            rss_total=rss_total,
            analyzed_count=total_count,
            hotlist_analyzed=news_count,
            rss_analyzed=rss_count,
            search_content=search_content,
            search_total=search_total,
            search_analyzed=search_count,
            rss_catalog=rss_catalog,
            rss_skipped_seen=rss_skipped_seen,
            rss_source_names=rss_source_names,
        )

    def _hydrate_structured_items(
        self,
        result: AIAnalysisResult,
        rss_catalog: Dict[str, Dict[str, str]],
        tier_limits: Optional[Dict[str, int]] = None,
    ) -> None:
        """用真实 rss_catalog 强覆盖 AI 返回的 item_id 对应元数据，杜绝 URL 幻觉与跨区重复。"""
        limits = tier_limits or {}
        used_urls: set[str] = set()
        dropped_ids: List[str] = []
        dropped_source_cap: List[str] = []
        overflow_picks: List[Dict[str, Any]] = []

        def _hydrate_list(raw_list: List[Dict[str, Any]], tier: str, limit: int) -> List[Dict[str, Any]]:
            out: List[Dict[str, Any]] = []
            source_counts: Dict[str, int] = {}
            max_per_source = MAX_OUTPUT_PER_SOURCE.get(tier, 0)
            for entry in raw_list or []:
                if len(out) >= limit:
                    break
                if not isinstance(entry, dict):
                    continue
                item_id = str(entry.get("item_id") or "").strip()
                meta = rss_catalog.get(item_id)
                if not meta:
                    if item_id:
                        dropped_ids.append(item_id)
                    continue
                url = meta["url"]
                canon_url = canonicalize_dedup_url(url)
                if not (url.startswith("http://") or url.startswith("https://")) or canon_url in used_urls:
                    continue
                source_key = (meta.get("feed_id") or meta.get("source") or "").strip().lower()
                if max_per_source > 0 and source_key and source_counts.get(source_key, 0) >= max_per_source:
                    dropped_source_cap.append(f"{tier}:{item_id}({source_key})")
                    if tier == "picks":
                        overflow_picks.append(entry)
                    continue
                title = _clean_plain(entry.get("title"), 48) or _clean_plain(meta["raw_title"], 64)
                if not title:
                    continue
                used_urls.add(canon_url)

                raw_tags = entry.get("tags")
                tags: List[str] = []
                if isinstance(raw_tags, list):
                    for tg in raw_tags:
                        t_clean = _clean_plain(tg, 12)
                        if t_clean and t_clean not in tags:
                            tags.append(t_clean)
                        if len(tags) >= 2:
                            break

                hydrated: Dict[str, Any] = {
                    "item_id": item_id,
                    "title": title,
                    "raw_title": meta["raw_title"],
                    "url": url,
                    "source": meta["source"],
                    "feed_id": meta["feed_id"],
                    "published": meta["published"],
                    "domain": _extract_domain(url),
                    "repo": _extract_github_repo(url),
                    "tags": tags,
                }
                if tier == "radar":
                    hydrated["summary"] = _clean_plain(entry.get("summary"), 110)
                    hydrated["impact"] = _clean_plain(entry.get("impact"), 80)
                elif tier == "picks":
                    hydrated["what_is_it"] = _clean_plain(entry.get("what_is_it"), 80)
                    hydrated["how_to_play"] = _clean_plain(entry.get("how_to_play"), 100)
                else:
                    one_liner = _clean_plain(entry.get("one_liner"), 72)
                    if not one_liner:
                        # 严禁在「顺手看看」里塞无简介的裸仓名
                        continue
                    hydrated["one_liner"] = one_liner
                if source_key:
                    source_counts[source_key] = source_counts.get(source_key, 0) + 1
                out.append(hydrated)
            return out

        more_limit = limits.get("more", 6)
        result.radar = _hydrate_list(result.radar, "radar", limits.get("radar", 2))
        result.picks = _hydrate_list(result.picks, "picks", limits.get("picks", 6))
        result.more = _hydrate_list(result.more, "more", more_limit)

        # 超额同源 picks 不直接蒸发：若 more 未满且符合同源上限，自动降级补进 more
        if overflow_picks and len(result.more) < more_limit:
            more_max_per_src = MAX_OUTPUT_PER_SOURCE.get("more", 0)
            more_src_counts: Dict[str, int] = {}
            for m_item in result.more:
                sk = (m_item.get("feed_id") or m_item.get("source") or "").strip().lower()
                if sk:
                    more_src_counts[sk] = more_src_counts.get(sk, 0) + 1
            demoted_ids: List[str] = []
            for entry in overflow_picks:
                if len(result.more) >= more_limit:
                    break
                item_id = str(entry.get("item_id") or "").strip()
                meta = rss_catalog.get(item_id)
                if not meta:
                    continue
                url = meta["url"]
                canon_url = canonicalize_dedup_url(url)
                if not (url.startswith("http://") or url.startswith("https://")) or canon_url in used_urls:
                    continue
                source_key = (meta.get("feed_id") or meta.get("source") or "").strip().lower()
                if more_max_per_src > 0 and source_key and more_src_counts.get(source_key, 0) >= more_max_per_src:
                    continue
                one_liner = _clean_plain(entry.get("what_is_it") or entry.get("one_liner") or entry.get("how_to_play"), 72)
                title = _clean_plain(entry.get("title"), 48) or _clean_plain(meta["raw_title"], 64)
                if not title or not one_liner:
                    continue
                used_urls.add(canon_url)
                if source_key:
                    more_src_counts[source_key] = more_src_counts.get(source_key, 0) + 1
                result.more.append({
                    "item_id": item_id,
                    "title": title,
                    "raw_title": meta["raw_title"],
                    "url": url,
                    "source": meta["source"],
                    "feed_id": meta["feed_id"],
                    "published": meta["published"],
                    "domain": _extract_domain(url),
                    "repo": _extract_github_repo(url),
                    "tags": [],
                    "one_liner": one_liner,
                })
                demoted_ids.append(item_id)
            if demoted_ids:
                print(f"[AI] 超额降级：同源 picks 补入顺手看看 -> {demoted_ids}")

        if dropped_ids:
            print(f"[AI] 防幻觉校验：丢弃不存在的 item_id -> {dropped_ids}")
        if dropped_source_cap:
            print(f"[AI] 多样性限流：跳过超额同源条目 -> {dropped_source_cap}")

        # 清理 keywords（最多 3 个短词，缺失时从标题回填）
        clean_kw: List[str] = []
        for kw in (result.keywords or []):
            k = _clean_plain(kw, 12)
            if k and k not in clean_kw:
                clean_kw.append(k)
            if len(clean_kw) >= 3:
                break
        if not clean_kw:
            for item in (result.radar + result.picks)[:3]:
                short = _clean_plain(item["title"], 10).rstrip("…")
                if short:
                    clean_kw.append(short)
        result.keywords = clean_kw

        # 同步生成兼容旧 formatter.py 的简要纯文本字段（零改动 TrendRadar 原生 HTML 报告）
        summary_parts: List[str] = []
        if result.radar:
            summary_parts.append(f"重大发布 {len(result.radar)} 条：" + "；".join(x["title"] for x in result.radar))
        if result.picks:
            summary_parts.append(f"好玩/能用 {len(result.picks)} 条：" + "；".join(x["title"] for x in result.picks[:3]))
        result.core_trends = "。".join(summary_parts) if summary_parts else "今日无高价值更新"
        lines = []
        for idx, item in enumerate(result.picks, 1):
            desc = " ".join(p for p in [item.get("what_is_it", ""), item.get("how_to_play", "")] if p)
            lines.append(f"{idx}. {item['title']}：{desc}")
        result.rss_insights = "\n".join(lines)

    def _format_rss_lane(self, catalog: Dict[str, Dict[str, str]]) -> str:
        """把 rss_catalog 的一个子集重建为候选 markdown 行（格式与 _prepare_news_content 一致）。"""
        lines: List[str] = []
        for item_id, meta in (catalog or {}).items():
            if not isinstance(meta, dict):
                continue
            source = (meta.get("source") or "").strip()
            title = (meta.get("raw_title") or "").strip()
            if not title:
                continue
            line = f"- [{item_id}] [{source}] {title}" if source else f"- [{item_id}] {title}"
            published = (meta.get("published") or "").strip()
            if published:
                line += f" | {published}"
            lines.append(line)
            summary = (meta.get("summary") or "").strip()
            if summary:
                lines.append(f"  摘要：{summary}")
        return "\n".join(lines)

    def _build_lane_prompt(self, base_user_prompt: str, rss_content: str, lane_count: int) -> str:
        """在已填充其他占位符的提示词里，替换 {rss_count} 与 {rss_content} 为单路内容。"""
        prompt = (base_user_prompt or "").replace("{rss_count}", str(lane_count))
        prompt = prompt.replace("{rss_content}", rss_content or "")
        return prompt

    def _run_single_ai_call(self, user_prompt: str) -> AIAnalysisResult:
        """执行一次 AI 调用 + 解析，并在 JSON 解析失败时重试修复一次。"""
        response = self._call_ai(user_prompt)
        result = self._parse_response(response)

        # JSON 解析失败时的重试兜底（仅重试一次）
        if result.error and "JSON 解析错误" in result.error:
            print(f"[AI] JSON 解析失败，尝试让 AI 修复...")
            retry_result = self._retry_fix_json(response, result.error)
            if retry_result and retry_result.success and not retry_result.error:
                print("[AI] JSON 修复成功")
                retry_result.raw_response = response
                return retry_result
            print("[AI] JSON 修复失败，标记分析异常（拒绝推送损坏 JSON）")
            result.success = False
            if retry_result and retry_result.error:
                result.error = retry_result.error

        return result

    def _interleave_items(
        self,
        first: List[Dict[str, Any]],
        second: List[Dict[str, Any]],
        limit: int,
        used_urls: set[str],
    ) -> List[Dict[str, Any]]:
        """按 first[0], second[0], first[1], second[1]... 交错合并，跳过重复 URL，凑够 limit 为止。"""
        merged: List[Dict[str, Any]] = []
        lane_first = first or []
        lane_second = second or []
        max_len = max(len(lane_first), len(lane_second))
        for idx in range(max_len):
            if len(merged) >= limit:
                break
            for lane in (lane_first, lane_second):
                if len(merged) >= limit:
                    break
                if idx >= len(lane):
                    continue
                item = lane[idx]
                url = canonicalize_dedup_url(item.get("url") or "")
                if not url or url in used_urls:
                    continue
                used_urls.add(url)
                merged.append(item)
        return merged

    def _call_ai(self, user_prompt: str) -> str:
        """调用 AI API（使用 LiteLLM）"""
        messages = []
        if self.system_prompt:
            messages.append({"role": "system", "content": self.system_prompt})
        messages.append({"role": "user", "content": user_prompt})

        return self.client.chat(messages)

    def _retry_fix_json(self, original_response: str, error_msg: str) -> Optional[AIAnalysisResult]:
        """
        JSON 解析失败时，请求 AI 修复 JSON（仅重试一次）

        使用轻量 prompt，不重复原始分析的 system prompt，节省 token。

        Args:
            original_response: AI 原始响应（JSON 格式有误）
            error_msg: JSON 解析的错误信息

        Returns:
            修复后的分析结果，失败时返回 None
        """
        messages = [
            {
                "role": "system",
                "content": (
                    "你是一个 JSON 修复助手。用户会提供一段格式有误的 JSON 和错误信息，"
                    "你需要修复 JSON 格式错误并返回正确的 JSON。\n"
                    "常见问题：字符串值内的双引号未转义、缺少逗号、字符串未正确闭合等。\n"
                    "只返回纯 JSON，不要包含 markdown 代码块标记（如 ```json）或任何说明文字。"
                ),
            },
            {
                "role": "user",
                "content": (
                    f"以下 JSON 解析失败：\n\n"
                    f"错误：{error_msg}\n\n"
                    f"原始内容：\n{original_response}\n\n"
                    f"请修复以上 JSON 中的格式问题（如值中的双引号改用中文引号「」或转义 \\\"、"
                    f"缺少逗号、不完整的字符串等），保持原始内容语义不变，只修复格式。"
                    f"直接返回修复后的纯 JSON。"
                ),
            },
        ]

        try:
            response = self.client.chat(messages)
            return self._parse_response(response)
        except Exception as e:
            print(f"[AI] 重试修复 JSON 异常: {type(e).__name__}: {e}")
            return None

    def _format_time_range(self, first_time: str, last_time: str) -> str:
        """格式化时间范围（简化显示，只保留时分）"""
        def extract_time(time_str: str) -> str:
            if not time_str:
                return "-"
            # 尝试提取 HH:MM 部分
            if " " in time_str:
                parts = time_str.split(" ")
                if len(parts) >= 2:
                    time_part = parts[1]
                    if ":" in time_part:
                        return time_part[:5]  # HH:MM
            elif ":" in time_str:
                return time_str[:5]
            # 处理 HH-MM 格式
            result = time_str[:5] if len(time_str) >= 5 else time_str
            if len(result) == 5 and result[2] == '-':
                result = result.replace('-', ':')
            return result

        first = extract_time(first_time)
        last = extract_time(last_time)

        if first == last or last == "-":
            return first
        return f"{first}~{last}"

    def _format_rank_timeline(self, rank_timeline: List[Dict]) -> str:
        """格式化排名时间线"""
        if not rank_timeline:
            return "-"

        parts = []
        for item in rank_timeline:
            time_str = item.get("time", "")
            if len(time_str) == 5 and time_str[2] == '-':
                time_str = time_str.replace('-', ':')
            rank = item.get("rank")
            if rank is None:
                parts.append(f"0({time_str})")
            else:
                parts.append(f"{rank}({time_str})")

        return "→".join(parts)

    def _prepare_standalone_content(self, standalone_data: Dict) -> tuple:
        """
        将独立展示区数据转为文本，注入 AI 分析 prompt

        Args:
            standalone_data: 独立展示区数据 {"platforms": [...], "rss_feeds": [...]}

        Returns:
            tuple: (格式化的文本内容, 独立展示区条目数)
        """
        lines = []

        # 热榜平台
        for platform in standalone_data.get("platforms", []):
            platform_id = platform.get("id", "")
            platform_name = platform.get("name", platform_id)
            items = platform.get("items", [])
            if not items:
                continue

            lines.append(f"### [{platform_name}]")
            for item in items:
                title = item.get("title", "")
                if not title:
                    continue

                line = f"- {title}"

                # 排名信息
                ranks = item.get("ranks", [])
                if ranks:
                    min_rank = min(ranks)
                    max_rank = max(ranks)
                    rank_str = f"{min_rank}" if min_rank == max_rank else f"{min_rank}-{max_rank}"
                    line += f" | 排名:{rank_str}"

                # 时间范围
                first_time = item.get("first_time", "")
                last_time = item.get("last_time", "")
                if first_time:
                    time_str = self._format_time_range(first_time, last_time)
                    line += f" | 时间:{time_str}"

                # 出现次数
                count = item.get("count", 1)
                if count > 1:
                    line += f" | 出现:{count}次"

                # 排名轨迹（如果启用）
                if self.include_rank_timeline:
                    rank_timeline = item.get("rank_timeline", [])
                    if rank_timeline:
                        timeline_str = self._format_rank_timeline(rank_timeline)
                        line += f" | 轨迹:{timeline_str}"

                lines.append(line)
            lines.append("")

        # RSS 源
        for feed in standalone_data.get("rss_feeds", []):
            feed_id = feed.get("id", "")
            feed_name = feed.get("name", feed_id)
            items = feed.get("items", [])
            if not items:
                continue

            lines.append(f"### [{feed_name}]")
            for item in items:
                title = item.get("title", "")
                if not title:
                    continue

                line = f"- {title}"
                published_at = item.get("published_at", "")
                if published_at:
                    line += f" | {published_at}"

                lines.append(line)
            lines.append("")

        standalone_count = sum(
            len(p.get("items", [])) for p in standalone_data.get("platforms", [])
        ) + sum(
            len(f.get("items", [])) for f in standalone_data.get("rss_feeds", [])
        )
        return "\n".join(lines), standalone_count

    def _parse_response(self, response: str) -> AIAnalysisResult:
        """解析 AI 响应"""
        result = AIAnalysisResult(raw_response=response)

        if not response or not response.strip():
            result.error = "AI 返回空响应"
            return result

        # 提取 JSON 文本（去掉 markdown 代码块标记）
        json_str = response

        if "```json" in response:
            parts = response.split("```json", 1)
            if len(parts) > 1:
                code_block = parts[1]
                end_idx = code_block.find("```")
                if end_idx != -1:
                    json_str = code_block[:end_idx]
                else:
                    json_str = code_block
        elif "```" in response:
            parts = response.split("```", 2)
            if len(parts) >= 2:
                json_str = parts[1]

        json_str = json_str.strip()
        if not json_str:
            result.error = "JSON 解析错误: 提取的 JSON 内容为空"
            result.success = False
            return result

        # 第一步：标准 JSON 解析
        data = None
        parse_error = None

        try:
            data = json.loads(json_str)
        except json.JSONDecodeError as e:
            parse_error = e

        # 第二步：json_repair 本地修复
        if data is None:
            try:
                from json_repair import repair_json
                repaired = repair_json(json_str, return_objects=True)
                if isinstance(repaired, dict):
                    data = repaired
                    print("[AI] JSON 本地修复成功（json_repair）")
            except Exception:
                pass

        # 两步都失败：标记 success=False，绝不把损坏的原始 JSON 推给用户
        if not isinstance(data, dict):
            if parse_error:
                error_context = json_str[max(0, parse_error.pos - 30):parse_error.pos + 30] if json_str and parse_error.pos else ""
                result.error = f"JSON 解析错误 (位置 {parse_error.pos}): {parse_error.msg}"
                if error_context:
                    result.error += f"，上下文: ...{error_context}..."
            else:
                result.error = "JSON 解析错误: 返回结构不是 JSON 对象"
            result.success = False
            return result

        # 解析成功，提取双层结构化字段并严格校验
        try:
            has_structured = any(isinstance(data.get(k), list) for k in ("radar", "picks", "more"))
            if not has_structured:
                result.error = "JSON 解析错误: 缺少 radar/picks/more 结构化数组"
                result.success = False
                return result

            def _as_dict_list(val: Any) -> List[Dict[str, Any]]:
                return [x for x in val if isinstance(x, dict)] if isinstance(val, list) else []

            result.radar = _as_dict_list(data.get("radar", []))
            result.picks = _as_dict_list(data.get("picks", []))
            result.more = _as_dict_list(data.get("more", []))
            raw_kw = data.get("keywords", [])
            result.keywords = [str(x).strip() for x in raw_kw if isinstance(x, (str, int, float)) and str(x).strip()] if isinstance(raw_kw, list) else []

            result.core_trends = _coerce_analysis_text(data.get("core_trends", ""))
            result.sentiment_controversy = _coerce_analysis_text(data.get("sentiment_controversy", ""))
            result.signals = _coerce_analysis_text(data.get("signals", ""))
            result.rss_insights = _coerce_analysis_text(data.get("rss_insights", ""))
            result.search_insights = _coerce_analysis_text(data.get("search_insights", ""))
            result.outlook_strategy = _coerce_analysis_text(data.get("outlook_strategy", ""))

            # 解析独立展示区概括
            summaries = data.get("standalone_summaries", {})
            if isinstance(summaries, dict):
                result.standalone_summaries = {
                    str(k): str(v) for k, v in summaries.items()
                }

            result.success = True
        except (KeyError, TypeError, AttributeError) as e:
            result.error = f"JSON 解析错误: 字段提取异常 {type(e).__name__}: {e}"
            result.success = False

        return result
