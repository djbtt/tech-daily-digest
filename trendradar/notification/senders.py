# coding=utf-8
"""
消息发送器模块

将报告数据发送到各种通知渠道：
- 飞书 (Feishu/Lark)
- 钉钉 (DingTalk)
- 企业微信 (WeCom/WeWork)
- Telegram
- 邮件 (Email)
- ntfy
- Bark
- Slack

每个发送函数都支持分批发送，并通过参数化配置实现与 CONFIG 的解耦。
"""

import smtplib
import time
import json
from datetime import datetime
from email.header import Header
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.utils import formataddr, formatdate, make_msgid
from pathlib import Path
from typing import Any, Callable, Dict, Optional
from urllib.parse import urlparse

import requests

from .batch import add_batch_headers, get_max_batch_header_size
from .formatters import convert_markdown_to_mrkdwn, strip_markdown


def _extract_ai_stats(ai_analysis) -> Optional[Dict]:
    """从 AI 分析结果中提取统计数据"""
    if not ai_analysis or not getattr(ai_analysis, "success", False):
        return None
    return {
        "total_news": getattr(ai_analysis, "total_news", 0),
        "analyzed_news": getattr(ai_analysis, "analyzed_news", 0),
        "max_news_limit": getattr(ai_analysis, "max_news_limit", 0),
        "hotlist_count": getattr(ai_analysis, "hotlist_count", 0),
        "rss_count": getattr(ai_analysis, "rss_count", 0),
        "search_count": getattr(ai_analysis, "search_count", 0),
        "hotlist_analyzed": getattr(ai_analysis, "hotlist_analyzed", 0),
        "rss_analyzed": getattr(ai_analysis, "rss_analyzed", 0),
        "search_analyzed": getattr(ai_analysis, "search_analyzed", 0),
        "standalone_analyzed": getattr(ai_analysis, "standalone_analyzed", 0),
        "ai_mode": getattr(ai_analysis, "ai_mode", ""),
        "include_rss": getattr(ai_analysis, "include_rss", True),
        "include_web_search": getattr(ai_analysis, "include_web_search", True),
        "include_standalone": getattr(ai_analysis, "include_standalone", False),
    }


def _render_ai_analysis(ai_analysis: Any, channel: str) -> str:
    """渲染 AI 分析内容为指定渠道格式"""
    if not ai_analysis:
        return ""

    try:
        from trendradar.ai.formatter import get_ai_analysis_renderer
        renderer = get_ai_analysis_renderer(channel)
        return renderer(ai_analysis)
    except ImportError:
        return ""


# === SMTP 邮件配置 ===
SMTP_CONFIGS = {
    # Gmail（使用 STARTTLS）
    "gmail.com": {"server": "smtp.gmail.com", "port": 587, "encryption": "TLS"},
    # QQ邮箱（使用 SSL，更稳定）
    "qq.com": {"server": "smtp.qq.com", "port": 465, "encryption": "SSL"},
    # Outlook（使用 STARTTLS）
    "outlook.com": {"server": "smtp-mail.outlook.com", "port": 587, "encryption": "TLS"},
    "hotmail.com": {"server": "smtp-mail.outlook.com", "port": 587, "encryption": "TLS"},
    "live.com": {"server": "smtp-mail.outlook.com", "port": 587, "encryption": "TLS"},
    # 网易邮箱（使用 SSL，更稳定）
    "163.com": {"server": "smtp.163.com", "port": 465, "encryption": "SSL"},
    "126.com": {"server": "smtp.126.com", "port": 465, "encryption": "SSL"},
    # 新浪邮箱（使用 SSL）
    "sina.com": {"server": "smtp.sina.com", "port": 465, "encryption": "SSL"},
    # 搜狐邮箱（使用 SSL）
    "sohu.com": {"server": "smtp.sohu.com", "port": 465, "encryption": "SSL"},
    # 天翼邮箱（使用 SSL）
    "189.cn": {"server": "smtp.189.cn", "port": 465, "encryption": "SSL"},
    # 阿里云邮箱（使用 TLS）
    "aliyun.com": {"server": "smtp.aliyun.com", "port": 465, "encryption": "TLS"},
    # Yandex邮箱（使用 TLS）
    "yandex.com": {"server": "smtp.yandex.com", "port": 465, "encryption": "TLS"},
    # iCloud邮箱（使用 SSL）
    "icloud.com": {"server": "smtp.mail.me.com", "port": 587, "encryption": "SSL"},
}


def send_to_feishu(
    webhook_url: str,
    report_data: Dict,
    report_type: str,
    update_info: Optional[Dict] = None,
    proxy_url: Optional[str] = None,
    mode: str = "daily",
    account_label: str = "",
    *,
    batch_size: int = 29000,
    batch_interval: float = 1.0,
    split_content_func: Callable = None,
    get_time_func: Callable = None,
    rss_items: Optional[list] = None,
    rss_new_items: Optional[list] = None,
    ai_analysis: Any = None,
    display_regions: Optional[Dict] = None,
    standalone_data: Optional[Dict] = None,
    search_items: Optional[list] = None,
    search_new_items: Optional[list] = None,
    show_search_snippet: bool = False,
) -> bool:
    """
    发送到飞书（支持分批发送，支持热榜+RSS+联网搜索合并+独立展示区）

    Args:
        webhook_url: 飞书 Webhook URL
        report_data: 报告数据
        report_type: 报告类型
        update_info: 更新信息（可选）
        proxy_url: 代理 URL（可选）
        mode: 报告模式 (daily/current)
        account_label: 账号标签（多账号时显示）
        batch_size: 批次大小（字节）
        batch_interval: 批次发送间隔（秒）
        split_content_func: 内容分批函数
        get_time_func: 获取当前时间的函数
        rss_items: RSS 统计条目列表（可选，用于合并推送）
        rss_new_items: RSS 新增条目列表（可选，用于新增区块）
        search_items: 联网搜索统计条目列表（可选）
        search_new_items: 联网搜索新增条目列表（可选）
        show_search_snippet: 是否在搜索结果下附带简短摘要

    Returns:
        bool: 发送是否成功
    """
    headers = {"Content-Type": "application/json"}
    proxies = None
    if proxy_url:
        proxies = {"http": proxy_url, "https": proxy_url}

    # 日志前缀
    log_prefix = f"飞书{account_label}" if account_label else "飞书"

    # 渲染 AI 分析内容并提取统计数据
    ai_content = _render_ai_analysis(ai_analysis, "feishu") if ai_analysis else None
    ai_stats = _extract_ai_stats(ai_analysis)

    # 预留批次头部空间，避免添加头部后超限
    header_reserve = get_max_batch_header_size("feishu")
    batches = split_content_func(
        report_data,
        "feishu",
        update_info,
        max_bytes=batch_size - header_reserve,
        mode=mode,
        rss_items=rss_items,
        rss_new_items=rss_new_items,
        ai_content=ai_content,
        standalone_data=standalone_data,
        ai_stats=ai_stats,
        report_type=report_type,
        search_items=search_items,
        search_new_items=search_new_items,
        show_search_snippet=show_search_snippet,
    )

    # 统一添加批次头部（已预留空间，不会超限）
    batches = add_batch_headers(batches, "feishu", batch_size)

    print(f"{log_prefix}消息分为 {len(batches)} 批次发送 [{report_type}]")

    # 逐批发送
    for i, batch_content in enumerate(batches, 1):
        content_size = len(batch_content.encode("utf-8"))
        print(
            f"发送{log_prefix}第 {i}/{len(batches)} 批次，大小：{content_size} 字节 [{report_type}]"
        )

        # 根据 webhook 域名选择 payload 格式
        # www.feishu.cn 使用纯文本格式，其他域名（open.feishu.cn/open.larksuite.com）使用卡片 2.0
        if "www.feishu.cn" in webhook_url:
            payload = {
                "msg_type": "text",
                "content": {
                    "text": batch_content,
                },
            }
        else:
            payload = {
                "msg_type": "interactive",
                "card": {
                    "schema": "2.0",
                    "body": {
                        "elements": [
                            {"tag": "markdown", "content": batch_content}
                        ]
                    },
                },
            }

        try:
            response = requests.post(
                webhook_url, headers=headers, json=payload, proxies=proxies, timeout=30
            )
            if response.status_code == 200:
                result = response.json()
                # 检查飞书的响应状态
                if result.get("StatusCode") == 0 or result.get("code") == 0:
                    print(f"{log_prefix}第 {i}/{len(batches)} 批次发送成功 [{report_type}]")
                    # 批次间间隔
                    if i < len(batches):
                        time.sleep(batch_interval)
                else:
                    error_msg = result.get("msg") or result.get("StatusMessage", "未知错误")
                    print(
                        f"{log_prefix}第 {i}/{len(batches)} 批次发送失败 [{report_type}]，错误：{error_msg}"
                    )
                    return False
            else:
                print(
                    f"{log_prefix}第 {i}/{len(batches)} 批次发送失败 [{report_type}]，状态码：{response.status_code}"
                )
                return False
        except Exception as e:
            print(f"{log_prefix}第 {i}/{len(batches)} 批次发送出错 [{report_type}]：{e}")
            return False

    print(f"{log_prefix}所有 {len(batches)} 批次发送完成 [{report_type}]")

    return True


def send_to_dingtalk(
    webhook_url: str,
    report_data: Dict,
    report_type: str,
    update_info: Optional[Dict] = None,
    proxy_url: Optional[str] = None,
    mode: str = "daily",
    account_label: str = "",
    *,
    batch_size: int = 20000,
    batch_interval: float = 1.0,
    split_content_func: Callable = None,
    rss_items: Optional[list] = None,
    rss_new_items: Optional[list] = None,
    ai_analysis: Any = None,
    display_regions: Optional[Dict] = None,
    standalone_data: Optional[Dict] = None,
    search_items: Optional[list] = None,
    search_new_items: Optional[list] = None,
    show_search_snippet: bool = False,
) -> bool:
    """
    发送到钉钉（支持分批发送，支持热榜+RSS+联网搜索合并+独立展示区）

    Args:
        webhook_url: 钉钉 Webhook URL
        report_data: 报告数据
        report_type: 报告类型
        update_info: 更新信息（可选）
        proxy_url: 代理 URL（可选）
        mode: 报告模式 (daily/current)
        account_label: 账号标签（多账号时显示）
        batch_size: 批次大小（字节）
        batch_interval: 批次发送间隔（秒）
        split_content_func: 内容分批函数
        rss_items: RSS 统计条目列表（可选，用于合并推送）
        rss_new_items: RSS 新增条目列表（可选，用于新增区块）
        search_items: 联网搜索统计条目列表（可选）
        search_new_items: 联网搜索新增条目列表（可选）
        show_search_snippet: 是否在搜索结果下附带简短摘要

    Returns:
        bool: 发送是否成功
    """
    headers = {"Content-Type": "application/json"}
    proxies = None
    if proxy_url:
        proxies = {"http": proxy_url, "https": proxy_url}

    # 日志前缀
    log_prefix = f"钉钉{account_label}" if account_label else "钉钉"

    # 渲染 AI 分析内容并提取统计数据
    ai_content = _render_ai_analysis(ai_analysis, "dingtalk") if ai_analysis else None
    ai_stats = _extract_ai_stats(ai_analysis)

    # 预留批次头部空间，避免添加头部后超限
    header_reserve = get_max_batch_header_size("dingtalk")
    batches = split_content_func(
        report_data,
        "dingtalk",
        update_info,
        max_bytes=batch_size - header_reserve,
        mode=mode,
        rss_items=rss_items,
        rss_new_items=rss_new_items,
        ai_content=ai_content,
        standalone_data=standalone_data,
        ai_stats=ai_stats,
        report_type=report_type,
        search_items=search_items,
        search_new_items=search_new_items,
        show_search_snippet=show_search_snippet,
    )

    # 统一添加批次头部（已预留空间，不会超限）
    batches = add_batch_headers(batches, "dingtalk", batch_size)

    print(f"{log_prefix}消息分为 {len(batches)} 批次发送 [{report_type}]")

    # 逐批发送
    for i, batch_content in enumerate(batches, 1):
        content_size = len(batch_content.encode("utf-8"))
        print(
            f"发送{log_prefix}第 {i}/{len(batches)} 批次，大小：{content_size} 字节 [{report_type}]"
        )

        payload = {
            "msgtype": "markdown",
            "markdown": {
                "title": f"TrendRadar 热点分析报告 - {report_type}",
                "text": batch_content,
            },
        }

        try:
            response = requests.post(
                webhook_url, headers=headers, json=payload, proxies=proxies, timeout=30
            )
            if response.status_code == 200:
                result = response.json()
                if result.get("errcode") == 0:
                    print(f"{log_prefix}第 {i}/{len(batches)} 批次发送成功 [{report_type}]")
                    # 批次间间隔
                    if i < len(batches):
                        time.sleep(batch_interval)
                else:
                    print(
                        f"{log_prefix}第 {i}/{len(batches)} 批次发送失败 [{report_type}]，错误：{result.get('errmsg')}"
                    )
                    return False
            else:
                print(
                    f"{log_prefix}第 {i}/{len(batches)} 批次发送失败 [{report_type}]，状态码：{response.status_code}"
                )
                return False
        except Exception as e:
            print(f"{log_prefix}第 {i}/{len(batches)} 批次发送出错 [{report_type}]：{e}")
            return False

    print(f"{log_prefix}所有 {len(batches)} 批次发送完成 [{report_type}]")

    return True


def send_to_wework(
    webhook_url: str,
    report_data: Dict,
    report_type: str,
    update_info: Optional[Dict] = None,
    proxy_url: Optional[str] = None,
    mode: str = "daily",
    account_label: str = "",
    *,
    batch_size: int = 4000,
    batch_interval: float = 1.0,
    msg_type: str = "markdown",
    split_content_func: Callable = None,
    rss_items: Optional[list] = None,
    rss_new_items: Optional[list] = None,
    ai_analysis: Any = None,
    display_regions: Optional[Dict] = None,
    standalone_data: Optional[Dict] = None,
    search_items: Optional[list] = None,
    search_new_items: Optional[list] = None,
    show_search_snippet: bool = False,
) -> bool:
    """
    发送到企业微信（支持分批发送，支持 markdown 和 text 两种格式，支持热榜+RSS+联网搜索合并+独立展示区）

    Args:
        webhook_url: 企业微信 Webhook URL
        report_data: 报告数据
        report_type: 报告类型
        update_info: 更新信息（可选）
        proxy_url: 代理 URL（可选）
        mode: 报告模式 (daily/current)
        account_label: 账号标签（多账号时显示）
        batch_size: 批次大小（字节）
        batch_interval: 批次发送间隔（秒）
        msg_type: 消息类型 (markdown/text)
        split_content_func: 内容分批函数
        rss_items: RSS 统计条目列表（可选，用于合并推送）
        rss_new_items: RSS 新增条目列表（可选，用于新增区块）
        search_items: 联网搜索统计条目列表（可选）
        search_new_items: 联网搜索新增条目列表（可选）
        show_search_snippet: 是否在搜索结果下附带简短摘要

    Returns:
        bool: 发送是否成功
    """
    headers = {"Content-Type": "application/json"}
    proxies = None
    if proxy_url:
        proxies = {"http": proxy_url, "https": proxy_url}

    # 日志前缀
    log_prefix = f"企业微信{account_label}" if account_label else "企业微信"

    # 获取消息类型配置（markdown 或 text）
    is_text_mode = msg_type.lower() == "text"

    if is_text_mode:
        print(f"{log_prefix}使用 text 格式（个人微信模式）[{report_type}]")
    else:
        print(f"{log_prefix}使用 markdown 格式（群机器人模式）[{report_type}]")

    # text 模式使用 wework_text，markdown 模式使用 wework
    header_format_type = "wework_text" if is_text_mode else "wework"

    # 渲染 AI 分析内容并提取统计数据
    ai_content = _render_ai_analysis(ai_analysis, "wework") if ai_analysis else None
    ai_stats = _extract_ai_stats(ai_analysis)

    # 获取分批内容，预留批次头部空间
    header_reserve = get_max_batch_header_size(header_format_type)
    batches = split_content_func(
        report_data, "wework", update_info, max_bytes=batch_size - header_reserve, mode=mode,
        rss_items=rss_items,
        rss_new_items=rss_new_items,
        ai_content=ai_content,
        standalone_data=standalone_data,
        ai_stats=ai_stats,
        report_type=report_type,
        search_items=search_items,
        search_new_items=search_new_items,
        show_search_snippet=show_search_snippet,
    )

    # 统一添加批次头部（已预留空间，不会超限）
    batches = add_batch_headers(batches, header_format_type, batch_size)

    print(f"{log_prefix}消息分为 {len(batches)} 批次发送 [{report_type}]")

    # 逐批发送
    for i, batch_content in enumerate(batches, 1):
        # 根据消息类型构建 payload
        if is_text_mode:
            # text 格式：去除 markdown 语法
            plain_content = strip_markdown(batch_content)
            payload = {"msgtype": "text", "text": {"content": plain_content}}
            content_size = len(plain_content.encode("utf-8"))
        else:
            # markdown 格式：保持原样
            payload = {"msgtype": "markdown", "markdown": {"content": batch_content}}
            content_size = len(batch_content.encode("utf-8"))

        print(
            f"发送{log_prefix}第 {i}/{len(batches)} 批次，大小：{content_size} 字节 [{report_type}]"
        )

        try:
            response = requests.post(
                webhook_url, headers=headers, json=payload, proxies=proxies, timeout=30
            )
            if response.status_code == 200:
                result = response.json()
                if result.get("errcode") == 0:
                    print(f"{log_prefix}第 {i}/{len(batches)} 批次发送成功 [{report_type}]")
                    # 批次间间隔
                    if i < len(batches):
                        time.sleep(batch_interval)
                else:
                    print(
                        f"{log_prefix}第 {i}/{len(batches)} 批次发送失败 [{report_type}]，错误：{result.get('errmsg')}"
                    )
                    return False
            else:
                print(
                    f"{log_prefix}第 {i}/{len(batches)} 批次发送失败 [{report_type}]，状态码：{response.status_code}"
                )
                return False
        except Exception as e:
            print(f"{log_prefix}第 {i}/{len(batches)} 批次发送出错 [{report_type}]：{e}")
            return False

    print(f"{log_prefix}所有 {len(batches)} 批次发送完成 [{report_type}]")

    return True


def send_to_telegram(
    bot_token: str,
    chat_id: str,
    report_data: Dict,
    report_type: str,
    update_info: Optional[Dict] = None,
    proxy_url: Optional[str] = None,
    mode: str = "daily",
    account_label: str = "",
    *,
    batch_size: int = 4000,
    batch_interval: float = 1.0,
    split_content_func: Callable = None,
    rss_items: Optional[list] = None,
    rss_new_items: Optional[list] = None,
    ai_analysis: Any = None,
    display_regions: Optional[Dict] = None,
    standalone_data: Optional[Dict] = None,
    search_items: Optional[list] = None,
    search_new_items: Optional[list] = None,
    show_search_snippet: bool = False,
) -> bool:
    """
    发送到 Telegram（支持分批发送，支持热榜+RSS+联网搜索合并+独立展示区）

    Args:
        bot_token: Telegram Bot Token
        chat_id: Telegram Chat ID
        report_data: 报告数据
        report_type: 报告类型
        update_info: 更新信息（可选）
        proxy_url: 代理 URL（可选）
        mode: 报告模式 (daily/current)
        account_label: 账号标签（多账号时显示）
        batch_size: 批次大小（字节）
        batch_interval: 批次发送间隔（秒）
        split_content_func: 内容分批函数
        rss_items: RSS 统计条目列表（可选，用于合并推送）
        rss_new_items: RSS 新增条目列表（可选，用于新增区块）
        search_items: 联网搜索统计条目列表（可选）
        search_new_items: 联网搜索新增条目列表（可选）
        show_search_snippet: 是否在搜索结果下附带简短摘要

    Returns:
        bool: 发送是否成功
    """
    headers = {"Content-Type": "application/json"}
    url = f"https://api.telegram.org/bot{bot_token}/sendMessage"

    proxies = None
    if proxy_url:
        proxies = {"http": proxy_url, "https": proxy_url}

    # 日志前缀
    log_prefix = f"Telegram{account_label}" if account_label else "Telegram"

    # 渲染 AI 分析内容并提取统计数据
    ai_content = _render_ai_analysis(ai_analysis, "telegram") if ai_analysis else None
    ai_stats = _extract_ai_stats(ai_analysis)

    # 获取分批内容，预留批次头部空间
    header_reserve = get_max_batch_header_size("telegram")
    batches = split_content_func(
        report_data, "telegram", update_info, max_bytes=batch_size - header_reserve, mode=mode,
        rss_items=rss_items,
        rss_new_items=rss_new_items,
        ai_content=ai_content,
        standalone_data=standalone_data,
        ai_stats=ai_stats,
        report_type=report_type,
        search_items=search_items,
        search_new_items=search_new_items,
        show_search_snippet=show_search_snippet,
    )

    # 统一添加批次头部（已预留空间，不会超限）
    batches = add_batch_headers(batches, "telegram", batch_size)

    print(f"{log_prefix}消息分为 {len(batches)} 批次发送 [{report_type}]")

    # 逐批发送
    for i, batch_content in enumerate(batches, 1):
        content_size = len(batch_content.encode("utf-8"))
        print(
            f"发送{log_prefix}第 {i}/{len(batches)} 批次，大小：{content_size} 字节 [{report_type}]"
        )

        payload = {
            "chat_id": chat_id,
            "text": batch_content,
            "parse_mode": "HTML",
            "disable_web_page_preview": True,
        }

        try:
            response = requests.post(
                url, headers=headers, json=payload, proxies=proxies, timeout=30
            )
            if response.status_code == 200:
                result = response.json()
                if result.get("ok"):
                    print(f"{log_prefix}第 {i}/{len(batches)} 批次发送成功 [{report_type}]")
                    # 批次间间隔
                    if i < len(batches):
                        time.sleep(batch_interval)
                else:
                    print(
                        f"{log_prefix}第 {i}/{len(batches)} 批次发送失败 [{report_type}]，错误：{result.get('description')}"
                    )
                    return False
            else:
                print(
                    f"{log_prefix}第 {i}/{len(batches)} 批次发送失败 [{report_type}]，状态码：{response.status_code}"
                )
                return False
        except Exception as e:
            print(f"{log_prefix}第 {i}/{len(batches)} 批次发送出错 [{report_type}]：{e}")
            return False

    print(f"{log_prefix}所有 {len(batches)} 批次发送完成 [{report_type}]")

    return True


def send_to_email(
    from_email: str,
    password: str,
    to_email: str,
    report_type: str,
    html_file_path: str,
    custom_smtp_server: Optional[str] = None,
    custom_smtp_port: Optional[int] = None,
    *,
    get_time_func: Callable = None,
) -> bool:
    """
    发送邮件通知

    Args:
        from_email: 发件人邮箱
        password: 邮箱密码/授权码
        to_email: 收件人邮箱（多个用逗号分隔）
        report_type: 报告类型
        html_file_path: HTML 报告文件路径
        custom_smtp_server: 自定义 SMTP 服务器（可选）
        custom_smtp_port: 自定义 SMTP 端口（可选）
        get_time_func: 获取当前时间的函数

    Returns:
        bool: 发送是否成功

    Note:
        AI 分析内容已在 HTML 生成时嵌入，无需再追加
    """
    try:
        if not html_file_path or not Path(html_file_path).exists():
            print(f"错误：HTML文件不存在或未提供: {html_file_path}")
            return False

        print(f"使用HTML文件: {html_file_path}")
        with open(html_file_path, "r", encoding="utf-8") as f:
            raw_html_content = f.read()

        # 净化为邮件专用 HTML：移除 JS 及纯浏览器交互控件（Tab/导出按钮等），全部主题平铺展开并缩小体积避免被邮箱截断
        from trendradar.report.html import prepare_html_for_email
        html_content = prepare_html_for_email(raw_html_content)
        raw_kb = len(raw_html_content.encode("utf-8")) / 1024
        mail_kb = len(html_content.encode("utf-8")) / 1024
        print(f"邮件 HTML 已适配（移除无效脚本与 Tab 按钮，内容全展开）：{raw_kb:.1f} KB -> {mail_kb:.1f} KB")

        domain = from_email.split("@")[-1].lower()

        if custom_smtp_server and custom_smtp_port:
            # 使用自定义 SMTP 配置
            smtp_server = custom_smtp_server
            smtp_port = int(custom_smtp_port)
            # 根据端口判断加密方式：465=SSL, 587=TLS
            if smtp_port == 465:
                use_tls = False  # SSL 模式（SMTP_SSL）
            elif smtp_port == 587:
                use_tls = True  # TLS 模式（STARTTLS）
            else:
                # 其他端口优先尝试 TLS（更安全，更广泛支持）
                use_tls = True
        elif domain in SMTP_CONFIGS:
            # 使用预设配置
            config = SMTP_CONFIGS[domain]
            smtp_server = config["server"]
            smtp_port = config["port"]
            use_tls = config["encryption"] == "TLS"
        else:
            print(f"未识别的邮箱服务商: {domain}，使用通用 SMTP 配置")
            smtp_server = f"smtp.{domain}"
            smtp_port = 587
            use_tls = True

        msg = MIMEMultipart("alternative")

        # 严格按照 RFC 标准设置 From header
        sender_name = "TrendRadar"
        msg["From"] = formataddr((sender_name, from_email))

        # 设置收件人
        recipients = [addr.strip() for addr in to_email.split(",")]
        if len(recipients) == 1:
            msg["To"] = recipients[0]
        else:
            msg["To"] = ", ".join(recipients)

        # 设置邮件主题
        now = get_time_func() if get_time_func else datetime.now()
        subject = f"TrendRadar 热点分析报告 - {report_type} - {now.strftime('%m月%d日 %H:%M')}"
        msg["Subject"] = Header(subject, "utf-8")

        # 设置其他标准 header
        msg["MIME-Version"] = "1.0"
        msg["Date"] = formatdate(localtime=True)
        msg["Message-ID"] = make_msgid()

        # 添加纯文本部分（作为备选）
        text_content = f"""
TrendRadar 热点分析报告
========================
报告类型：{report_type}
生成时间：{now.strftime('%Y-%m-%d %H:%M:%S')}

请使用支持HTML的邮件客户端查看完整报告内容。
        """
        text_part = MIMEText(text_content, "plain", "utf-8")
        msg.attach(text_part)

        html_part = MIMEText(html_content, "html", "utf-8")
        msg.attach(html_part)

        print(f"正在发送邮件到 {to_email}...")
        print(f"SMTP 服务器: {smtp_server}:{smtp_port}")
        print(f"发件人: {from_email}")

        try:
            if use_tls:
                # TLS 模式
                server = smtplib.SMTP(smtp_server, smtp_port, timeout=30)
                server.set_debuglevel(0)  # 设为1可以查看详细调试信息
                server.ehlo()
                server.starttls()
                server.ehlo()
            else:
                # SSL 模式
                server = smtplib.SMTP_SSL(smtp_server, smtp_port, timeout=30)
                server.set_debuglevel(0)
                server.ehlo()

            # 登录
            server.login(from_email, password)

            # 发送邮件
            server.send_message(msg)
            server.quit()

            print(f"邮件发送成功 [{report_type}] -> {to_email}")
            return True

        except smtplib.SMTPServerDisconnected:
            print("邮件发送失败：服务器意外断开连接，请检查网络或稍后重试")
            return False

    except smtplib.SMTPAuthenticationError as e:
        print("邮件发送失败：认证错误，请检查邮箱和密码/授权码")
        print(f"详细错误: {str(e)}")
        return False
    except smtplib.SMTPRecipientsRefused as e:
        print(f"邮件发送失败：收件人地址被拒绝 {e}")
        return False
    except smtplib.SMTPSenderRefused as e:
        print(f"邮件发送失败：发件人地址被拒绝 {e}")
        return False
    except smtplib.SMTPDataError as e:
        print(f"邮件发送失败：邮件数据错误 {e}")
        return False
    except smtplib.SMTPConnectError as e:
        print(f"邮件发送失败：无法连接到 SMTP 服务器 {smtp_server}:{smtp_port}")
        print(f"详细错误: {str(e)}")
        return False
    except Exception as e:
        print(f"邮件发送失败 [{report_type}]：{e}")
        import traceback
        traceback.print_exc()
        return False


def send_to_ntfy(
    server_url: str,
    topic: str,
    token: Optional[str],
    report_data: Dict,
    report_type: str,
    update_info: Optional[Dict] = None,
    proxy_url: Optional[str] = None,
    mode: str = "daily",
    account_label: str = "",
    *,
    batch_size: int = 3800,
    split_content_func: Callable = None,
    rss_items: Optional[list] = None,
    rss_new_items: Optional[list] = None,
    ai_analysis: Any = None,
    display_regions: Optional[Dict] = None,
    standalone_data: Optional[Dict] = None,
    search_items: Optional[list] = None,
    search_new_items: Optional[list] = None,
    show_search_snippet: bool = False,
) -> bool:
    """
    发送到 ntfy（支持分批发送，严格遵守4KB限制，支持热榜+RSS+联网搜索合并+独立展示区）

    Args:
        server_url: ntfy 服务器 URL
        topic: ntfy 主题
        token: ntfy 访问令牌（可选）
        report_data: 报告数据
        report_type: 报告类型
        update_info: 更新信息（可选）
        proxy_url: 代理 URL（可选）
        mode: 报告模式 (daily/current)
        account_label: 账号标签（多账号时显示）
        batch_size: 批次大小（字节）
        split_content_func: 内容分批函数
        rss_items: RSS 统计条目列表（可选，用于合并推送）
        rss_new_items: RSS 新增条目列表（可选，用于新增区块）
        search_items: 联网搜索统计条目列表（可选）
        search_new_items: 联网搜索新增条目列表（可选）
        show_search_snippet: 是否在搜索结果下附带简短摘要

    Returns:
        bool: 发送是否成功
    """
    # 日志前缀
    log_prefix = f"ntfy{account_label}" if account_label else "ntfy"

    # 避免 HTTP header 编码问题
    report_type_en_map = {
        "全天汇总": "Daily Summary",
        "当前榜单": "Current Ranking",
        "增量分析": "Incremental Update",
        "通知连通性测试": "Notification Test",
    }
    report_type_en = report_type_en_map.get(report_type, "News Report")

    headers = {
        "Content-Type": "text/plain; charset=utf-8",
        "Markdown": "yes",
        "Title": report_type_en,
        "Priority": "default",
        "Tags": "news",
    }

    if token:
        headers["Authorization"] = f"Bearer {token}"

    # 构建完整URL，确保格式正确
    base_url = server_url.rstrip("/")
    if not base_url.startswith(("http://", "https://")):
        base_url = f"https://{base_url}"
    url = f"{base_url}/{topic}"

    proxies = None
    if proxy_url:
        proxies = {"http": proxy_url, "https": proxy_url}

    # 渲染 AI 分析内容并提取统计数据
    ai_content = _render_ai_analysis(ai_analysis, "ntfy") if ai_analysis else None
    ai_stats = _extract_ai_stats(ai_analysis)

    # 获取分批内容，预留批次头部空间
    header_reserve = get_max_batch_header_size("ntfy")
    batches = split_content_func(
        report_data, "ntfy", update_info, max_bytes=batch_size - header_reserve, mode=mode,
        rss_items=rss_items,
        rss_new_items=rss_new_items,
        ai_content=ai_content,
        standalone_data=standalone_data,
        ai_stats=ai_stats,
        report_type=report_type,
        search_items=search_items,
        search_new_items=search_new_items,
        show_search_snippet=show_search_snippet,
    )

    # 统一添加批次头部（已预留空间，不会超限）
    batches = add_batch_headers(batches, "ntfy", batch_size)

    total_batches = len(batches)
    print(f"{log_prefix}消息分为 {total_batches} 批次发送 [{report_type}]")

    # 反转批次顺序，使得在ntfy客户端显示时顺序正确
    # ntfy显示最新消息在上面，所以我们从最后一批开始推送
    reversed_batches = list(reversed(batches))

    print(f"{log_prefix}将按反向顺序推送（最后批次先推送），确保客户端显示顺序正确")

    # 逐批发送（反向顺序）
    success_count = 0
    for idx, batch_content in enumerate(reversed_batches, 1):
        # 计算正确的批次编号（用户视角的编号）
        actual_batch_num = total_batches - idx + 1

        content_size = len(batch_content.encode("utf-8"))
        print(
            f"发送{log_prefix}第 {actual_batch_num}/{total_batches} 批次（推送顺序: {idx}/{total_batches}），大小：{content_size} 字节 [{report_type}]"
        )

        # 检查消息大小，确保不超过4KB
        if content_size > 4096:
            print(f"警告：{log_prefix}第 {actual_batch_num} 批次消息过大（{content_size} 字节），可能被拒绝")

        # 更新 headers 的批次标识
        current_headers = headers.copy()
        if total_batches > 1:
            current_headers["Title"] = f"{report_type_en} ({actual_batch_num}/{total_batches})"

        try:
            response = requests.post(
                url,
                headers=current_headers,
                data=batch_content.encode("utf-8"),
                proxies=proxies,
                timeout=30,
            )

            if response.status_code == 200:
                print(f"{log_prefix}第 {actual_batch_num}/{total_batches} 批次发送成功 [{report_type}]")
                success_count += 1
                if idx < total_batches:
                    # 公共服务器建议 2-3 秒，自托管可以更短
                    interval = 2 if "ntfy.sh" in server_url else 1
                    time.sleep(interval)
            elif response.status_code == 429:
                print(
                    f"{log_prefix}第 {actual_batch_num}/{total_batches} 批次速率限制 [{report_type}]，等待后重试"
                )
                time.sleep(10)  # 等待10秒后重试
                # 重试一次
                retry_response = requests.post(
                    url,
                    headers=current_headers,
                    data=batch_content.encode("utf-8"),
                    proxies=proxies,
                    timeout=30,
                )
                if retry_response.status_code == 200:
                    print(f"{log_prefix}第 {actual_batch_num}/{total_batches} 批次重试成功 [{report_type}]")
                    success_count += 1
                else:
                    print(
                        f"{log_prefix}第 {actual_batch_num}/{total_batches} 批次重试失败，状态码：{retry_response.status_code}"
                    )
            elif response.status_code == 413:
                print(
                    f"{log_prefix}第 {actual_batch_num}/{total_batches} 批次消息过大被拒绝 [{report_type}]，消息大小：{content_size} 字节"
                )
            else:
                print(
                    f"{log_prefix}第 {actual_batch_num}/{total_batches} 批次发送失败 [{report_type}]，状态码：{response.status_code}"
                )
                try:
                    print(f"错误详情：{response.text}")
                except:
                    pass

        except requests.exceptions.ConnectTimeout:
            print(f"{log_prefix}第 {actual_batch_num}/{total_batches} 批次连接超时 [{report_type}]")
        except requests.exceptions.ReadTimeout:
            print(f"{log_prefix}第 {actual_batch_num}/{total_batches} 批次读取超时 [{report_type}]")
        except requests.exceptions.ConnectionError as e:
            print(f"{log_prefix}第 {actual_batch_num}/{total_batches} 批次连接错误 [{report_type}]：{e}")
        except Exception as e:
            print(f"{log_prefix}第 {actual_batch_num}/{total_batches} 批次发送异常 [{report_type}]：{e}")

    # 判断整体发送是否成功
    if success_count == total_batches:
        print(f"{log_prefix}所有 {total_batches} 批次发送完成 [{report_type}]")
    elif success_count > 0:
        print(f"{log_prefix}部分发送成功：{success_count}/{total_batches} 批次 [{report_type}]")
    else:
        print(f"{log_prefix}发送完全失败 [{report_type}]")
        return False

    return True


def send_to_bark(
    bark_url: str,
    report_data: Dict,
    report_type: str,
    update_info: Optional[Dict] = None,
    proxy_url: Optional[str] = None,
    mode: str = "daily",
    account_label: str = "",
    *,
    batch_size: int = 3600,
    batch_interval: float = 1.0,
    split_content_func: Callable = None,
    rss_items: Optional[list] = None,
    rss_new_items: Optional[list] = None,
    ai_analysis: Any = None,
    display_regions: Optional[Dict] = None,
    standalone_data: Optional[Dict] = None,
    search_items: Optional[list] = None,
    search_new_items: Optional[list] = None,
    show_search_snippet: bool = False,
) -> bool:
    """
    发送到 Bark（支持分批发送，使用 markdown 格式，支持热榜+RSS+联网搜索合并+独立展示区）

    Args:
        bark_url: Bark URL（包含 device_key）
        report_data: 报告数据
        report_type: 报告类型
        update_info: 更新信息（可选）
        proxy_url: 代理 URL（可选）
        mode: 报告模式 (daily/current)
        account_label: 账号标签（多账号时显示）
        batch_size: 批次大小（字节）
        batch_interval: 批次发送间隔（秒）
        split_content_func: 内容分批函数
        rss_items: RSS 统计条目列表（可选，用于合并推送）
        rss_new_items: RSS 新增条目列表（可选，用于新增区块）
        search_items: 联网搜索统计条目列表（可选）
        search_new_items: 联网搜索新增条目列表（可选）
        show_search_snippet: 是否在搜索结果下附带简短摘要

    Returns:
        bool: 发送是否成功
    """
    # 日志前缀
    log_prefix = f"Bark{account_label}" if account_label else "Bark"

    proxies = None
    if proxy_url:
        proxies = {"http": proxy_url, "https": proxy_url}

    # 解析 Bark URL，提取 device_key 和 API 端点
    # Bark URL 格式: https://api.day.app/device_key 或 https://bark.day.app/device_key
    parsed_url = urlparse(bark_url)
    device_key = parsed_url.path.strip('/').split('/')[0] if parsed_url.path else None

    if not device_key:
        print(f"{log_prefix} URL 格式错误，无法提取 device_key: {bark_url}")
        return False

    # 构建正确的 API 端点
    api_endpoint = f"{parsed_url.scheme}://{parsed_url.netloc}/push"

    # 渲染 AI 分析内容并提取统计数据
    ai_content = _render_ai_analysis(ai_analysis, "bark") if ai_analysis else None
    ai_stats = _extract_ai_stats(ai_analysis)

    # 获取分批内容，预留批次头部空间
    header_reserve = get_max_batch_header_size("bark")
    batches = split_content_func(
        report_data, "bark", update_info, max_bytes=batch_size - header_reserve, mode=mode,
        rss_items=rss_items,
        rss_new_items=rss_new_items,
        ai_content=ai_content,
        standalone_data=standalone_data,
        ai_stats=ai_stats,
        report_type=report_type,
        search_items=search_items,
        search_new_items=search_new_items,
        show_search_snippet=show_search_snippet,
    )

    # 统一添加批次头部（已预留空间，不会超限）
    batches = add_batch_headers(batches, "bark", batch_size)

    total_batches = len(batches)
    print(f"{log_prefix}消息分为 {total_batches} 批次发送 [{report_type}]")

    # 反转批次顺序，使得在Bark客户端显示时顺序正确
    # Bark显示最新消息在上面，所以我们从最后一批开始推送
    reversed_batches = list(reversed(batches))

    print(f"{log_prefix}将按反向顺序推送（最后批次先推送），确保客户端显示顺序正确")

    # 逐批发送（反向顺序）
    success_count = 0
    for idx, batch_content in enumerate(reversed_batches, 1):
        # 计算正确的批次编号（用户视角的编号）
        actual_batch_num = total_batches - idx + 1

        content_size = len(batch_content.encode("utf-8"))
        print(
            f"发送{log_prefix}第 {actual_batch_num}/{total_batches} 批次（推送顺序: {idx}/{total_batches}），大小：{content_size} 字节 [{report_type}]"
        )

        # 检查消息大小（Bark使用APNs，限制4KB）
        if content_size > 4096:
            print(
                f"警告：{log_prefix}第 {actual_batch_num}/{total_batches} 批次消息过大（{content_size} 字节），可能被拒绝"
            )

        # 构建JSON payload
        payload = {
            "title": report_type,
            "markdown": batch_content,
            "device_key": device_key,
            "sound": "default",
            "group": "TrendRadar",
            "action": "none",  # 点击推送跳到 APP 不弹出弹框,方便阅读
        }

        try:
            response = requests.post(
                api_endpoint,
                json=payload,
                proxies=proxies,
                timeout=30,
            )

            if response.status_code == 200:
                result = response.json()
                if result.get("code") == 200:
                    print(f"{log_prefix}第 {actual_batch_num}/{total_batches} 批次发送成功 [{report_type}]")
                    success_count += 1
                    # 批次间间隔
                    if idx < total_batches:
                        time.sleep(batch_interval)
                else:
                    print(
                        f"{log_prefix}第 {actual_batch_num}/{total_batches} 批次发送失败 [{report_type}]，错误：{result.get('message', '未知错误')}"
                    )
            else:
                print(
                    f"{log_prefix}第 {actual_batch_num}/{total_batches} 批次发送失败 [{report_type}]，状态码：{response.status_code}"
                )
                try:
                    print(f"错误详情：{response.text}")
                except:
                    pass

        except requests.exceptions.ConnectTimeout:
            print(f"{log_prefix}第 {actual_batch_num}/{total_batches} 批次连接超时 [{report_type}]")
        except requests.exceptions.ReadTimeout:
            print(f"{log_prefix}第 {actual_batch_num}/{total_batches} 批次读取超时 [{report_type}]")
        except requests.exceptions.ConnectionError as e:
            print(f"{log_prefix}第 {actual_batch_num}/{total_batches} 批次连接错误 [{report_type}]：{e}")
        except Exception as e:
            print(f"{log_prefix}第 {actual_batch_num}/{total_batches} 批次发送异常 [{report_type}]：{e}")

    # 判断整体发送是否成功
    if success_count == total_batches:
        print(f"{log_prefix}所有 {total_batches} 批次发送完成 [{report_type}]")
    elif success_count > 0:
        print(f"{log_prefix}部分发送成功：{success_count}/{total_batches} 批次 [{report_type}]")
    else:
        print(f"{log_prefix}发送完全失败 [{report_type}]")
        return False

    return True


def send_to_slack(
    webhook_url: str,
    report_data: Dict,
    report_type: str,
    update_info: Optional[Dict] = None,
    proxy_url: Optional[str] = None,
    mode: str = "daily",
    account_label: str = "",
    *,
    batch_size: int = 4000,
    batch_interval: float = 1.0,
    split_content_func: Callable = None,
    rss_items: Optional[list] = None,
    rss_new_items: Optional[list] = None,
    ai_analysis: Any = None,
    display_regions: Optional[Dict] = None,
    standalone_data: Optional[Dict] = None,
    search_items: Optional[list] = None,
    search_new_items: Optional[list] = None,
    show_search_snippet: bool = False,
) -> bool:
    """
    发送到 Slack（支持分批发送，使用 mrkdwn 格式，支持热榜+RSS+联网搜索合并+独立展示区）

    Args:
        webhook_url: Slack Webhook URL
        report_data: 报告数据
        report_type: 报告类型
        update_info: 更新信息（可选）
        proxy_url: 代理 URL（可选）
        mode: 报告模式 (daily/current)
        account_label: 账号标签（多账号时显示）
        batch_size: 批次大小（字节）
        batch_interval: 批次发送间隔（秒）
        split_content_func: 内容分批函数
        rss_items: RSS 统计条目列表（可选，用于合并推送）
        rss_new_items: RSS 新增条目列表（可选，用于新增区块）
        search_items: 联网搜索统计条目列表（可选）
        search_new_items: 联网搜索新增条目列表（可选）
        show_search_snippet: 是否在搜索结果下附带简短摘要

    Returns:
        bool: 发送是否成功
    """
    headers = {"Content-Type": "application/json"}
    proxies = None
    if proxy_url:
        proxies = {"http": proxy_url, "https": proxy_url}

    # 日志前缀
    log_prefix = f"Slack{account_label}" if account_label else "Slack"

    # 渲染 AI 分析内容并提取统计数据
    ai_content = _render_ai_analysis(ai_analysis, "slack") if ai_analysis else None
    ai_stats = _extract_ai_stats(ai_analysis)

    # 获取分批内容，预留批次头部空间
    header_reserve = get_max_batch_header_size("slack")
    batches = split_content_func(
        report_data, "slack", update_info, max_bytes=batch_size - header_reserve, mode=mode,
        rss_items=rss_items,
        rss_new_items=rss_new_items,
        ai_content=ai_content,
        standalone_data=standalone_data,
        ai_stats=ai_stats,
        report_type=report_type,
        search_items=search_items,
        search_new_items=search_new_items,
        show_search_snippet=show_search_snippet,
    )

    # 统一添加批次头部（已预留空间，不会超限）
    batches = add_batch_headers(batches, "slack", batch_size)

    print(f"{log_prefix}消息分为 {len(batches)} 批次发送 [{report_type}]")

    # 逐批发送
    for i, batch_content in enumerate(batches, 1):
        # 转换 Markdown 到 mrkdwn 格式
        mrkdwn_content = convert_markdown_to_mrkdwn(batch_content)

        content_size = len(mrkdwn_content.encode("utf-8"))
        print(
            f"发送{log_prefix}第 {i}/{len(batches)} 批次，大小：{content_size} 字节 [{report_type}]"
        )

        # 构建 Slack payload（使用简单的 text 字段，支持 mrkdwn）
        payload = {"text": mrkdwn_content}

        try:
            response = requests.post(
                webhook_url, headers=headers, json=payload, proxies=proxies, timeout=30
            )

            # Slack Incoming Webhooks 成功时返回 "ok" 文本
            if response.status_code == 200 and response.text == "ok":
                print(f"{log_prefix}第 {i}/{len(batches)} 批次发送成功 [{report_type}]")
                # 批次间间隔
                if i < len(batches):
                    time.sleep(batch_interval)
            else:
                error_msg = response.text if response.text else f"状态码：{response.status_code}"
                print(
                    f"{log_prefix}第 {i}/{len(batches)} 批次发送失败 [{report_type}]，错误：{error_msg}"
                )
                return False
        except Exception as e:
            print(f"{log_prefix}第 {i}/{len(batches)} 批次发送出错 [{report_type}]：{e}")
            return False

    print(f"{log_prefix}所有 {len(batches)} 批次发送完成 [{report_type}]")

    return True


def _esc(text: str) -> str:
    import html as _html
    return _html.escape(str(text or ""), quote=True)


_WEEKDAYS_ZH = ("周一", "周二", "周三", "周四", "周五", "周六", "周日")
_WECHAT_BLOCKED_DOMAINS = {"twitter.com", "x.com", "t.co"}
_CN_READ_DOMAINS = {"appinn.com", "iplaysoft.com", "sspai.com", "v2ex.com", "hellogithub.com", "ruanyifeng.com"}


def _source_meta(source: str) -> tuple[str, str, str]:
    """返回 (短名, 浅色圆点色, 深色圆点色)，用于克制的中性来源徽记。"""
    s = (source or "").lower()
    if "openai" in s:
        return "OpenAI", "#1F5B54", "#6EB5AC"
    if "google" in s and "ai" in s:
        return "Google AI", "#3C6688", "#82B0D6"
    if "changelog" in s:
        return "Changelog", "#6B588C", "#B2A1CE"
    if "hn 300" in s or "300+" in s:
        return "HN 300+", "#B86B2F", "#D99259"
    if "show hn" in s:
        return "Show HN", "#B86B2F", "#D99259"
    if "hacker news" in s:
        return "HN", "#B86B2F", "#D99259"
    if "小众软件" in s or "appinn" in s:
        return "小众软件", "#9E4F3D", "#DC9180"
    if "异次元" in s or "iplaysoft" in s:
        return "异次元", "#3B6E8C", "#80B4D2"
    if "alternativeto" in s:
        return "AlternativeTo", "#2E6F5E", "#73B8A6"
    if "it's foss" in s or "itsfoss" in s:
        return "It's FOSS", "#5A6B2F", "#A6B975"
    if "ghacks" in s:
        return "gHacks", "#6C5642", "#B59C84"
    if "少数派" in s or "sspai" in s:
        return "少数派", "#A93F28", "#E2856E"
    if "v2ex" in s:
        return "V2EX", "#5A5852", "#AEABA1"
    if "hellogithub" in s:
        return "HelloGitHub", "#2F6F65", "#76B7AD"
    if "selfh.st" in s or "selfhst" in s:
        return "selfh.st", "#4A6274", "#8EAAC0"
    if "阮一峰" in s or "ruanyifeng" in s:
        return "阮一峰", "#7D5414", "#DFB56A"
    if "trending" in s:
        return "GitHub", "#4E4B44", "#B6B2A6"
    if "python" in s:
        return "Python", "#3C6688", "#82B0D6"
    if "typescript" in s:
        return "TypeScript", "#3C6688", "#82B0D6"
    if "blog" in s:
        return "GitHub Blog", "#4E4B44", "#B6B2A6"
    return (source or "RSS")[:12], "#6B675E", "#A8A397"


def _short_domain(url: str, fallback: str = "") -> str:
    """提取用于卡片按钮展示的短域名（不含 www.）。"""
    if fallback:
        return fallback
    from urllib.parse import urlparse
    try:
        host = (urlparse(url).hostname or "").lower().strip()
        return host[4:] if host.startswith("www.") else host
    except Exception:
        return ""


def _is_wechat_blocked(domain: str) -> bool:
    d = (domain or "").lower().strip()
    return any(d == b or d.endswith("." + b) for b in _WECHAT_BLOCKED_DOMAINS)


def _is_cn_read_domain(domain: str) -> bool:
    d = (domain or "").lower().strip()
    return any(d == c or d.endswith("." + c) for c in _CN_READ_DOMAINS)


def _safe_url(url: str) -> str:
    u = (url or "").strip()
    return u if (u.startswith("http://") or u.startswith("https://")) else ""


def _minify_css(css: str) -> str:
    """安全压缩内联 CSS（去注释/换行/冗余空白），保持单文件 1 RTT 首屏加载。"""
    import re as _re
    out = _re.sub(r"/\*.*?\*/", "", css, flags=_re.S)
    out = _re.sub(r"\s+", " ", out)
    out = _re.sub(r"\s*([{};,])\s*", r"\1", out)
    out = _re.sub(r":\s+", ":", out)
    out = out.replace(";}", "}")
    return out.strip()


def _digest_css(page: str = "daily") -> str:
    """暖纸墨色 / 深炭墨色双主题零依赖 CSS 设计系统，按页按需裁剪并压缩。"""
    base = """
  :root {
    color-scheme: light dark;
    --bg: #F6F5F0;
    --surface: #FFFFFF;
    --surface-subtle: #EFEDE6;
    --surface-radar: #FBF4F0;
    --surface-evergreen: #EFF2F0;
    --text: #1B1A17;
    --text-muted: #4E4B44;
    --text-dim: #6B675E;
    --border: #E4E1D8;
    --border-strong: #D2CEC2;
    --shadow-card: 0 1px 2px rgba(27, 26, 23, .04);
    --shadow-radar: 0 1px 3px rgba(169, 63, 40, .06);
    --accent: #1F5B54;
    --accent-soft: #E7F0EE;
    --radar: #A93F28;
    --radar-soft: #F5E5DF;
    --radar-border: #E8C5BA;
    --evergreen: #365664;
    --evergreen-soft: #E3EAED;
    --evergreen-border: #C7D2D6;
    --evergreen-pick-bg: #E6EDEE;
    --warn-text: #7D5414;
    --warn-bg: #F6EFE2;
    --font-sans: -apple-system, BlinkMacSystemFont, "SF Pro Text", "PingFang SC",
      "HarmonyOS Sans SC", "MiSans", "Hiragino Sans GB", "Noto Sans CJK SC",
      "Microsoft YaHei", "Segoe UI", system-ui, sans-serif;
    --font-mono: ui-monospace, "SF Mono", Menlo, Monaco, "Cascadia Mono", Consolas, monospace;
    --r-xs: 6px;
    --r-sm: 10px;
    --r-md: 14px;
  }
  @media (prefers-color-scheme: dark) {
    :root {
      --bg: #161614;
      --surface: #1F1F1C;
      --surface-subtle: #272722;
      --surface-radar: #261C19;
      --surface-evergreen: #1C2021;
      --text: #ECEAE3;
      --text-muted: #B6B2A6;
      --text-dim: #999488;
      --border: #2F2E2A;
      --border-strong: #403E38;
      --shadow-card: none;
      --shadow-radar: none;
      --accent: #6EB5AC;
      --accent-soft: #1D302D;
      --radar: #E2856E;
      --radar-soft: #3A2621;
      --radar-border: #59362D;
      --evergreen: #90B7C8;
      --evergreen-soft: #222E33;
      --evergreen-border: #36454B;
      --evergreen-pick-bg: #212B2F;
      --warn-text: #DFB56A;
      --warn-bg: #31291B;
    }
  }"""
    if page == "archive":
        extra = """
  .search-box {
    width: 100%;
    min-height: 44px;
    padding: 0 14px;
    margin: 4px 0 20px;
    border: 1px solid var(--border-strong);
    border-radius: var(--r-sm);
    background: var(--surface);
    color: var(--text);
    font-family: inherit;
    font-size: 14.5px;
  }
  .month-title {
    margin: 22px 0 8px 2px;
    font-size: 13px;
    font-weight: 600;
    color: var(--text-muted);
    font-variant-numeric: tabular-nums;
  }
  .arch-list {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: var(--r-md);
    overflow: hidden;
  }
  .arch-row {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    min-height: 56px;
    padding: 10px 14px;
    text-decoration: none;
    border-top: 1px solid var(--border);
  }
  .arch-row:first-child { border-top: none; }
  .arch-row:active { background: var(--surface-subtle); }
  .arch-main { min-width: 0; flex: 1; }
  .arch-date {
    display: flex;
    align-items: center;
    gap: 6px;
    font-size: 14.5px;
    font-weight: 650;
    font-variant-numeric: tabular-nums;
    color: var(--text);
  }
  .arch-kw {
    margin-top: 2px;
    font-size: 12.5px;
    color: var(--text-dim);
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
  }
  .arch-chev { color: var(--text-dim); font-size: 16px; flex: 0 0 auto; }
"""
    elif page == "evergreen":
        extra = """
  .search-box {
    width: 100%;
    min-height: 44px;
    padding: 0 14px;
    margin: 6px 0 12px;
    border: 1px solid var(--border-strong);
    border-radius: var(--r-sm);
    background: var(--surface);
    color: var(--text);
    font-family: inherit;
    font-size: 14.5px;
  }
  .filter-strip {
    display: flex;
    gap: 8px;
    overflow-x: auto;
    padding: 2px 0 10px;
    -webkit-overflow-scrolling: touch;
    scrollbar-width: none;
  }
  .filter-strip::-webkit-scrollbar { display: none; }
  .f-pill {
    flex: 0 0 auto;
    min-height: 36px;
    padding: 0 12px;
    border-radius: 999px;
    border: 1px solid var(--border-strong);
    background: var(--surface);
    color: var(--text-muted);
    font-family: inherit;
    font-size: 12.5px;
    font-weight: 600;
    cursor: pointer;
    white-space: nowrap;
  }
  .f-pill.active {
    background: var(--evergreen-soft);
    border-color: var(--evergreen);
    color: var(--evergreen);
  }
  .status-pills {
    display: flex;
    gap: 8px;
    margin-bottom: 14px;
  }
  .eg-list { display: flex; flex-direction: column; gap: 10px; }
  .eg-acc {
    background: var(--surface-evergreen);
    border: 1px solid var(--evergreen-border);
    border-left: 3px solid var(--evergreen);
    border-radius: var(--r-md);
    overflow: hidden;
  }
  .eg-acc summary {
    list-style: none;
    cursor: pointer;
    padding: 14px 14px 14px 13px;
    min-height: 60px;
    display: block;
  }
  .eg-acc summary::-webkit-details-marker { display: none; }
  .eg-acc-top {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    margin-bottom: 6px;
  }
  .eg-acc-title {
    font-size: 15.5px;
    font-weight: 700;
    line-height: 1.4;
    color: var(--text);
    overflow-wrap: anywhere;
  }
  .eg-acc-sub {
    margin-top: 6px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    font-size: 12.5px;
    color: var(--text-dim);
  }
  .eg-acc-body {
    padding: 0 14px 0 13px;
    border-top: 1px dashed var(--evergreen-border);
  }
  .eg-acc[open] .chev { display: inline-block; transform: rotate(180deg); }
"""
    else:
        extra = ""

    evergreen_card_css = """
  .eg-card {
    background: var(--surface-evergreen);
    border: 1px solid var(--evergreen-border);
    border-left: 3px solid var(--evergreen);
    border-radius: var(--r-md);
    padding: 16px 15px 0 14px;
    box-shadow: var(--shadow-card);
    min-width: 0;
  }
  .eg-badge {
    display: inline-flex;
    align-items: center;
    padding: 2px 7px;
    border-radius: var(--r-xs);
    background: var(--evergreen-soft);
    color: var(--evergreen);
    font-size: 11.5px;
    font-weight: 600;
    line-height: 1.35;
    font-variant-numeric: tabular-nums;
    white-space: nowrap;
  }
  .eg-badge-ghost {
    background: transparent;
    border: 1px solid var(--evergreen-border);
    color: var(--text-dim);
  }
  .eg-domain {
    font-size: 12px;
    color: var(--text-dim);
    white-space: nowrap;
  }
  .eg-title {
    margin: 0;
    font-size: 16.5px;
    line-height: 1.42;
    font-weight: 700;
    letter-spacing: -0.01em;
    color: var(--text);
    overflow-wrap: anywhere;
  }
  .eg-opts {
    margin-top: 12px;
    border-top: 1px dashed var(--evergreen-border);
  }
  .eg-opt {
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    gap: 10px;
    padding: 10px 0;
    min-height: 44px;
    text-decoration: none;
    border-top: 1px solid var(--evergreen-border);
    color: var(--text);
  }
  .eg-opt:first-child { border-top: none; }
  a.eg-opt:active { opacity: .68; }
  .eg-opt-main { min-width: 0; flex: 1; font-size: 14px; line-height: 1.5; overflow-wrap: anywhere; }
  .eg-opt-name { font-weight: 650; color: var(--text); margin-right: 6px; }
  .eg-opt-verdict { color: var(--text-muted); }
  .eg-opt-arrow { color: var(--evergreen); font-size: 13.5px; font-weight: 600; flex: 0 0 auto; padding-top: 2px; }
  .eg-pick {
    margin-top: 10px;
    padding: 10px 12px;
    background: var(--evergreen-pick-bg);
    border-left: 2px solid var(--evergreen);
    border-radius: 0 var(--r-xs) var(--r-xs) 0;
  }
  .eg-pick-head {
    font-size: 12.5px;
    font-weight: 700;
    color: var(--evergreen);
    margin-bottom: 3px;
  }
  .eg-pick p {
    margin: 0;
    font-size: 13.5px;
    line-height: 1.58;
    color: var(--text-muted);
    overflow-wrap: anywhere;
  }
  .eg-meta-foot {
    margin-top: 12px;
    display: flex;
    flex-wrap: wrap;
    gap: 6px;
    align-items: center;
  }
  .eg-tag {
    display: inline-flex;
    align-items: center;
    padding: 1px 7px;
    border-radius: var(--r-xs);
    border: 1px solid var(--evergreen-border);
    background: transparent;
    color: var(--text-muted);
    font-size: 11.5px;
    font-weight: 500;
    line-height: 1.4;
  }
  .eg-note {
    margin: 8px 0 0;
    font-size: 12px;
    line-height: 1.5;
    color: var(--text-dim);
    overflow-wrap: anywhere;
  }
  .eg-actions {
    display: flex;
    align-items: stretch;
    margin: 12px -15px 0 -14px;
    border-top: 1px dashed var(--evergreen-border);
  }
  .eg-actions .action-open { color: var(--evergreen); }
  .eg-actions .action-copy { border-left-color: var(--evergreen-border); }
  .eg-acc .eg-actions { margin: 12px -14px 0 -13px; }
""" if page in ("daily", "evergreen") else ""

    raw = base + """
  * { box-sizing: border-box; -webkit-tap-highlight-color: transparent; }
  html { -webkit-text-size-adjust: 100%; text-size-adjust: 100%; }
  body {
    margin: 0;
    padding: 0;
    background: var(--bg);
    color: var(--text);
    font-family: var(--font-sans);
    font-size: 15px;
    line-height: 1.65;
    -webkit-font-smoothing: antialiased;
  }
  a { color: inherit; }
  :focus-visible { outline: 2px solid var(--accent); outline-offset: 2px; border-radius: 6px; }
  .wrap {
    max-width: 640px;
    margin: 0 auto;
    padding:
      calc(14px + env(safe-area-inset-top))
      max(16px, env(safe-area-inset-right))
      calc(36px + env(safe-area-inset-bottom))
      max(16px, env(safe-area-inset-left));
  }
  .notice {
    display: none;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
    margin-bottom: 12px;
    padding: 10px 12px;
    background: var(--warn-bg);
    color: var(--warn-text);
    border: 1px solid var(--border);
    border-radius: var(--r-sm);
    font-size: 13px;
    line-height: 1.4;
  }
  .notice.show { display: flex; }
  .notice a {
    color: var(--accent);
    font-weight: 600;
    text-decoration: none;
    white-space: nowrap;
    min-height: 32px;
    display: inline-flex;
    align-items: center;
  }
  .masthead {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 12px;
    min-height: 44px;
  }
  .masthead-title {
    margin: 0;
    font-size: 18px;
    font-weight: 700;
    letter-spacing: -0.02em;
    font-variant-numeric: tabular-nums;
    line-height: 1.3;
  }
  .masthead-issue {
    font-weight: 500;
    font-size: 14px;
    color: var(--text-dim);
    margin-left: 6px;
  }
  .archive-btn {
    display: inline-flex;
    align-items: center;
    gap: 4px;
    min-height: 44px;
    padding: 0 12px;
    border-radius: var(--r-sm);
    border: 1px solid var(--border);
    background: var(--surface);
    color: var(--text-muted);
    text-decoration: none;
    font-size: 13px;
    font-weight: 600;
    white-space: nowrap;
    flex: 0 0 auto;
  }
  .archive-btn:active { background: var(--surface-subtle); }
  .status-bar {
    margin: 2px 0 18px;
    padding-bottom: 12px;
    border-bottom: 1px solid var(--border-strong);
    font-size: 13px;
    color: var(--text-dim);
    font-variant-numeric: tabular-nums;
    display: flex;
    align-items: center;
    gap: 6px;
    flex-wrap: wrap;
  }
  .radar-dot {
    width: 7px;
    height: 7px;
    border-radius: 50%;
    background: var(--radar);
    display: inline-block;
    flex: 0 0 auto;
  }
  .section { margin-top: 24px; }
  .section:first-of-type { margin-top: 0; }
  .section-title {
    margin: 0 0 10px 2px;
    font-size: 13px;
    line-height: 1.4;
    font-weight: 600;
    letter-spacing: .03em;
    color: var(--text-muted);
    display: flex;
    align-items: center;
    gap: 6px;
  }
  .cards { display: flex; flex-direction: column; gap: 12px; }
  .card {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: var(--r-md);
    padding: 16px 16px 0;
    box-shadow: var(--shadow-card);
    min-width: 0;
  }
  .radar-card {
    background: var(--surface-radar);
    border: 1px solid var(--radar-border);
    border-top: 2px solid var(--radar);
    box-shadow: var(--shadow-radar);
  }
  .fault-card {
    background: var(--surface-radar);
    border: 1px solid var(--radar-border);
    border-top: 2px solid var(--radar);
    border-radius: var(--r-md);
    padding: 20px 18px;
  }
  .fault-title {
    margin: 0 0 8px;
    font-size: 17px;
    font-weight: 700;
    color: var(--radar);
  }
  .fault-desc {
    margin: 0 0 14px;
    font-size: 14px;
    line-height: 1.65;
    color: var(--text-muted);
    overflow-wrap: anywhere;
  }
  .card-meta {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
    margin-bottom: 10px;
    min-width: 0;
  }
  .chips {
    display: flex;
    align-items: center;
    gap: 6px;
    flex-wrap: wrap;
    min-width: 0;
  }
  .src-chip {
    display: inline-flex;
    align-items: center;
    gap: 5px;
    padding: 2px 8px;
    border-radius: var(--r-xs);
    background: var(--surface-subtle);
    color: var(--text-muted);
    font-size: 11.5px;
    font-weight: 600;
    line-height: 1.35;
    white-space: nowrap;
  }
  .src-dot {
    width: 6px;
    height: 6px;
    border-radius: 50%;
    background: var(--dot-l, #6B675E);
    display: inline-block;
    flex: 0 0 auto;
  }
  @media (prefers-color-scheme: dark) {
    .src-dot { background: var(--dot-d, #A8A397); }
  }
  .radar-badge {
    display: inline-flex;
    align-items: center;
    padding: 2px 7px;
    border-radius: var(--r-xs);
    background: var(--radar-soft);
    color: var(--radar);
    font-size: 11.5px;
    font-weight: 600;
    line-height: 1.35;
    white-space: nowrap;
  }
  .tag {
    display: inline-flex;
    align-items: center;
    padding: 2px 7px;
    border-radius: var(--r-xs);
    background: var(--surface-subtle);
    color: var(--text-dim);
    font-size: 11.5px;
    font-weight: 600;
    line-height: 1.35;
    white-space: nowrap;
  }
  .tag-accent {
    background: var(--accent-soft);
    color: var(--accent);
  }
  .item-time {
    font-size: 12px;
    color: var(--text-dim);
    font-variant-numeric: tabular-nums;
    white-space: nowrap;
    flex: 0 0 auto;
  }
  .card-title {
    margin: 0;
    font-size: 16.5px;
    line-height: 1.42;
    font-weight: 650;
    letter-spacing: -0.01em;
    overflow-wrap: anywhere;
  }
  .radar-card .card-title {
    font-size: 18px;
    font-weight: 700;
    letter-spacing: -0.015em;
  }
  .card-title a {
    text-decoration: none;
    color: var(--text);
  }
  .card-title a:active { color: var(--accent); }
  .repo-slug {
    margin: 4px 0 0;
    font-family: var(--font-mono);
    font-size: 12px;
    line-height: 1.45;
    color: var(--text-dim);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }
  .radar-summary {
    margin: 10px 0 0;
    font-size: 14.5px;
    line-height: 1.65;
    color: var(--text-muted);
    overflow-wrap: anywhere;
  }
  .kv-list {
    display: grid;
    gap: 8px;
    margin: 12px 0 0;
  }
  .kv {
    display: grid;
    grid-template-columns: 44px 1fr;
    gap: 8px;
    font-size: 14.5px;
    line-height: 1.62;
  }
  .kv dt {
    color: var(--text-dim);
    font-size: 12px;
    font-weight: 600;
    padding-top: 3px;
  }
  .kv dd {
    margin: 0;
    color: var(--text-muted);
    min-width: 0;
    overflow-wrap: anywhere;
  }
  .radar-card .kv dt { color: var(--radar); }
  .card-actions {
    display: flex;
    align-items: stretch;
    margin: 14px -16px 0;
    border-top: 1px solid var(--border);
  }
  .radar-card .card-actions { border-top-color: var(--radar-border); }
  .action-open {
    flex: 1 1 auto;
    min-width: 0;
    min-height: 44px;
    padding: 0 14px 0 16px;
    display: inline-flex;
    align-items: center;
    gap: 4px;
    text-decoration: none;
    color: var(--accent);
    font-size: 13.5px;
    font-weight: 600;
  }
  .radar-card .action-open { color: var(--radar); }
  .action-open:active { background: var(--surface-subtle); border-bottom-left-radius: var(--r-md); }
  .action-domain {
    color: var(--text-dim);
    font-weight: 400;
    font-size: 12.5px;
    overflow: hidden;
    text-overflow: ellipsis;
    white-space: nowrap;
    max-width: 130px;
  }
  .action-copy {
    flex: 0 0 auto;
    min-width: 88px;
    min-height: 44px;
    padding: 0 14px;
    border: none;
    border-left: 1px solid var(--border);
    background: transparent;
    color: var(--text-dim);
    font-family: inherit;
    font-size: 13px;
    font-weight: 500;
    cursor: pointer;
    border-bottom-right-radius: var(--r-md);
  }
  .radar-card .action-copy { border-left-color: var(--radar-border); }
  .action-copy.full {
    flex: 1 1 auto;
    border-left: none;
    border-bottom-left-radius: var(--r-md);
    color: var(--warn-text);
    background: var(--warn-bg);
    font-weight: 600;
  }
  .action-copy:active { background: var(--surface-subtle); }
  .action-copy.copied {
    color: var(--accent);
    background: var(--accent-soft);
    font-weight: 600;
  }
  .copy-fallback {
    display: none;
    padding: 8px 14px 12px;
    border-top: 1px dashed var(--border);
    background: var(--surface-subtle);
    border-radius: 0 0 var(--r-md) var(--r-md);
  }
  .copy-fallback.show { display: block; }
  .copy-fallback input {
    width: 100%;
    min-height: 38px;
    padding: 6px 10px;
    border: 1px solid var(--border-strong);
    border-radius: var(--r-xs);
    background: var(--surface);
    color: var(--text);
    font-family: var(--font-mono);
    font-size: 12px;
  }
  .copy-fallback span {
    display: block;
    margin-top: 5px;
    font-size: 12px;
    color: var(--text-dim);
  }
  .quiet-note {
    margin: 14px 2px 0;
    font-size: 13px;
    color: var(--text-dim);
  }
  .more-drawer {
    margin-top: 24px;
    border: 1px solid var(--border);
    border-radius: var(--r-sm);
    background: transparent;
  }
  .more-drawer summary {
    list-style: none;
    cursor: pointer;
    min-height: 48px;
    padding: 0 14px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    font-size: 13.5px;
    font-weight: 600;
    color: var(--text-muted);
  }
  .more-drawer summary::-webkit-details-marker { display: none; }
  .more-count {
    color: var(--text-dim);
    font-size: 12.5px;
    font-weight: 500;
    font-variant-numeric: tabular-nums;
  }
  .more-drawer[open] .chev { display: inline-block; transform: rotate(180deg); }
  .more-list { border-top: 1px solid var(--border); }
  .more-row {
    display: flex;
    align-items: flex-start;
    justify-content: space-between;
    gap: 10px;
    padding: 12px 14px;
    min-height: 52px;
    text-decoration: none;
    border-top: 1px solid var(--border);
  }
  .more-row:first-child { border-top: none; }
  .more-row:active { background: var(--surface-subtle); }
  .more-main { min-width: 0; flex: 1; }
  .more-title {
    font-size: 14.5px;
    font-weight: 600;
    line-height: 1.4;
    color: var(--text);
    overflow-wrap: anywhere;
  }
  .more-desc {
    margin-top: 3px;
    font-size: 13px;
    line-height: 1.5;
    color: var(--text-muted);
    overflow-wrap: anywhere;
  }
  .more-meta {
    margin-top: 4px;
    display: inline-flex;
    align-items: center;
    gap: 5px;
    font-size: 12px;
    color: var(--text-dim);
    font-variant-numeric: tabular-nums;
  }
  .more-arrow {
    color: var(--accent);
    font-size: 14px;
    font-weight: 600;
    padding-top: 2px;
    flex: 0 0 auto;
  }
  .empty-state {
    text-align: center;
    padding: 36px 20px;
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: var(--r-md);
  }
  .empty-state p {
    margin: 0 0 18px;
    font-size: 15px;
    color: var(--text-muted);
  }
  .empty-actions {
    display: flex;
    justify-content: center;
    gap: 10px;
    flex-wrap: wrap;
  }
  .btn-pill {
    display: inline-flex;
    align-items: center;
    justify-content: center;
    min-height: 44px;
    padding: 0 18px;
    border-radius: var(--r-sm);
    border: 1px solid var(--border-strong);
    background: var(--surface);
    color: var(--text);
    text-decoration: none;
    font-size: 14px;
    font-weight: 600;
  }
  .btn-pill.primary {
    border-color: var(--accent);
    color: var(--accent);
    background: var(--accent-soft);
  }
  .pager {
    margin-top: 28px;
    border: 1px solid var(--border);
    border-radius: var(--r-sm);
    background: var(--surface);
    display: grid;
    grid-template-columns: 1fr 1fr 1fr;
    overflow: hidden;
  }
  .pager a, .pager span {
    min-height: 48px;
    display: flex;
    align-items: center;
    justify-content: center;
    font-size: 13px;
    font-weight: 600;
    text-decoration: none;
    color: var(--text-muted);
    font-variant-numeric: tabular-nums;
    padding: 0 6px;
    text-align: center;
  }
  .pager > * + * { border-left: 1px solid var(--border); }
  .pager a:active { background: var(--surface-subtle); }
  .pager .disabled { color: var(--text-dim); font-weight: 400; }
  .warn-drawer {
    margin-top: 16px;
    border: 1px solid var(--border);
    border-radius: var(--r-sm);
    background: var(--warn-bg);
    color: var(--warn-text);
    font-size: 12.5px;
  }
  .warn-drawer summary {
    list-style: none;
    cursor: pointer;
    min-height: 40px;
    padding: 0 12px;
    display: flex;
    align-items: center;
    justify-content: space-between;
  }
  .warn-drawer summary::-webkit-details-marker { display: none; }
  .warn-drawer p { margin: 0; padding: 0 12px 10px; line-height: 1.5; }
  footer {
    margin-top: 20px;
    text-align: center;
    font-size: 12px;
    color: var(--text-dim);
    font-variant-numeric: tabular-nums;
    line-height: 1.6;
  }
  @media (max-width: 375px) {
    .wrap {
      padding-left: max(12px, env(safe-area-inset-left));
      padding-right: max(12px, env(safe-area-inset-right));
    }
    .card { padding: 14px 14px 0; }
    .card-actions { margin: 12px -14px 0; }
    .action-open { padding-left: 14px; }
    .action-domain { max-width: 105px; }
    .action-copy { min-width: 78px; padding: 0 10px; }
  }
  @media (min-width: 768px) {
    .wrap { padding-top: 32px; padding-bottom: 56px; }
    .card { padding: 20px 22px 0; }
    .card-actions { margin: 16px -22px 0; }
    .action-open { padding-left: 22px; }
    .card-title { font-size: 17px; }
  }
  @media (prefers-reduced-motion: reduce) {
    *, *::before, *::after { transition: none !important; animation: none !important; }
  }
"""
    return _minify_css(raw + evergreen_card_css + extra)


def _digest_js() -> str:
    """极轻原生 JS：三阶微信安全复制链接 + 往期/旧缓存提示。"""
    return """
(function(){
  function fallbackInput(btn, url){
    var card = btn.closest('.card, .eg-card, .eg-acc');
    if (!card) return;
    var box = card.querySelector('.copy-fallback');
    if (!box) return;
    box.classList.add('show');
    var inp = box.querySelector('input');
    if (inp) { inp.value = url; inp.focus(); inp.select(); }
    btn.textContent = '请长按复制';
  }
  function markCopied(btn){
    var orig = btn.getAttribute('data-label') || '复制';
    btn.textContent = '已复制 ✓';
    btn.classList.add('copied');
    setTimeout(function(){ btn.textContent = orig; btn.classList.remove('copied'); }, 1800);
  }
  document.addEventListener('click', function(e){
    var btn = e.target.closest && e.target.closest('.action-copy');
    if (!btn) return;
    var url = btn.getAttribute('data-url') || '';
    if (!url) return;
    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(url).then(function(){ markCopied(btn); }, function(){
        try {
          var ta = document.createElement('textarea');
          ta.value = url; ta.style.position = 'fixed'; ta.style.opacity = '0';
          document.body.appendChild(ta); ta.focus(); ta.select();
          var ok = document.execCommand && document.execCommand('copy');
          document.body.removeChild(ta);
          if (ok) markCopied(btn); else fallbackInput(btn, url);
        } catch (err) { fallbackInput(btn, url); }
      });
    } else {
      try {
        var ta = document.createElement('textarea');
        ta.value = url; ta.style.position = 'fixed'; ta.style.opacity = '0';
        document.body.appendChild(ta); ta.focus(); ta.select();
        var ok = document.execCommand && document.execCommand('copy');
        document.body.removeChild(ta);
        if (ok) markCopied(btn); else fallbackInput(btn, url);
      } catch (err) { fallbackInput(btn, url); }
    }
  });
  var root = document.documentElement;
  var pageDate = root.getAttribute('data-date') || '';
  if (pageDate) {
    var d = new Date();
    var pad = function(n){ return (n < 10 ? '0' : '') + n; };
    var today = d.getFullYear() + '-' + pad(d.getMonth() + 1) + '-' + pad(d.getDate());
    var path = (location.pathname || '');
    var isDatedFile = /\\d{4}-\\d{2}-\\d{2}\\.html$/.test(path);
    if (pageDate < today && !isDatedFile) {
      var cb = document.getElementById('cache-notice');
      if (cb) {
        var link = cb.querySelector('a');
        if (link) link.href = './index.html?t=' + Date.now();
        cb.classList.add('show');
      }
    } else if (pageDate < today && isDatedFile) {
      var ab = document.getElementById('old-issue-notice');
      if (ab) ab.classList.add('show');
    }
  }
})();
"""


def _load_json_dict(path) -> dict:
    try:
        if path.exists():
            data = json.loads(path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return data
    except Exception:
        pass
    return {}


def _save_seen_urls(urls: list[str], date_slug: str, retention_days: int = 45) -> None:
    """追加记录本次已推送 URL（统一规范化去锚点与尾斜杠）并清理超过 retention_days 的旧记录。"""
    from datetime import datetime, timedelta
    from pathlib import Path
    from trendradar.utils.url import canonicalize_dedup_url

    path = Path("state/seen_urls.json")
    path.parent.mkdir(parents=True, exist_ok=True)
    seen = _load_json_dict(path)
    cutoff = (datetime.strptime(date_slug, "%Y-%m-%d") - timedelta(days=retention_days)).strftime("%Y-%m-%d")
    pruned: dict[str, str] = {}
    for k, v in seen.items():
        if not k or not isinstance(v, str):
            continue
        date_val = v.strip()
        if date_val < cutoff:
            continue
        canon = canonicalize_dedup_url(str(k))
        if canon and (canon not in pruned or date_val > pruned[canon]):
            pruned[canon] = date_val
    for u in urls:
        u_clean = _safe_url(u)
        canon = canonicalize_dedup_url(u_clean) if u_clean else ""
        if canon:
            pruned[canon] = date_slug
    path.write_text(json.dumps(pruned, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")


def _render_card_actions(url: str, domain: str) -> str:
    safe_u = _esc(url)
    short_d = _short_domain(url, domain)
    if _is_wechat_blocked(short_d):
        return (
            f'<div class="card-actions">'
            f'  <button type="button" class="action-copy full" data-label="复制链接（微信易拦截）" data-url="{safe_u}">复制链接（微信易拦截）</button>'
            f'</div>'
            f'<div class="copy-fallback"><input type="text" readonly aria-label="原文链接"><span>长按上方网址复制到浏览器打开</span></div>'
        )
    verb = "阅读原文" if _is_cn_read_domain(short_d) else "打开原文"
    domain_html = f'<span class="action-domain">· {_esc(short_d)}</span>' if short_d else ""
    return (
        f'<div class="card-actions">'
        f'  <a class="action-open" href="{safe_u}" rel="noopener noreferrer">{verb} {domain_html} <span aria-hidden="true">↗</span></a>'
        f'  <button type="button" class="action-copy" data-label="复制" data-url="{safe_u}" aria-live="polite">复制</button>'
        f'</div>'
        f'<div class="copy-fallback"><input type="text" readonly aria-label="原文链接"><span>长按上方网址复制到浏览器打开</span></div>'
    )


def _render_src_chip(source: str) -> str:
    label, dot_l, dot_d = _source_meta(source)
    return (
        f'<span class="src-chip" style="--dot-l:{dot_l};--dot-d:{dot_d}">'
        f'<span class="src-dot" aria-hidden="true"></span>{_esc(label)}</span>'
    )


def _load_evergreen_topics() -> tuple[list[dict], list[dict]]:
    """读取 config/evergreen.yaml，返回 (domains, items)。缺失或解析失败安全返回空列表。"""
    from pathlib import Path
    path = Path("config/evergreen.yaml")
    if not path.exists():
        return [], []
    try:
        import yaml
        data = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        domains = [d for d in (data.get("domains") or []) if isinstance(d, dict) and d.get("id")]
        items = [x for x in (data.get("items") or []) if isinstance(x, dict) and x.get("id") and x.get("title")]
        return domains, items
    except Exception as e:
        print(f"[Evergreen] 读取题库失败（跳过科普卡）: {e}")
        return [], []


def _pick_evergreen_topic(
    domains: list[dict],
    items: list[dict],
    state: dict,
    date_slug: str,
    weekday: int,
    cooldown_days: int = 45,
) -> Optional[dict]:
    """按规则选出今日 1 题：priority:true 优先 FIFO → 当日星期最久未播 → 全局最久未播。"""
    from datetime import datetime, timedelta
    if not items:
        return None
    last_shown = state.get("last_shown") if isinstance(state.get("last_shown"), dict) else {}
    priority_done = set(state.get("priority_done") or []) if isinstance(state.get("priority_done"), list) else set()
    cutoff = (datetime.strptime(date_slug, "%Y-%m-%d") - timedelta(days=cooldown_days)).strftime("%Y-%m-%d")

    def _is_cool(item: dict) -> bool:
        d = last_shown.get(item["id"], "")
        return bool(d and d >= cutoff and d != date_slug)

    # 1. 「你来点题」优先队列（无视星期限制）
    prio = [x for x in items if x.get("priority") and x["id"] not in priority_done]
    if prio:
        prio.sort(key=lambda x: int(x.get("issue_no") or 9999))
        return prio[0]

    # 若今日已经播过某一题（同日重跑），稳定返回同一题
    for x in items:
        if last_shown.get(x["id"]) == date_slug:
            return x

    # 2. 按当日星期匹配 domain，优先从未播过 > 最久未播
    today_domain_ids = {d["id"] for d in domains if d.get("weekday") == weekday}
    day_pool = [x for x in items if x.get("domain") in today_domain_ids and not _is_cool(x)]
    if not day_pool:
        day_pool = [x for x in items if x.get("domain") in today_domain_ids]
    if not day_pool:
        day_pool = [x for x in items if not _is_cool(x)] or list(items)

    day_pool.sort(key=lambda x: (last_shown.get(x["id"], "0000-00-00"), int(x.get("issue_no") or 9999)))
    return day_pool[0]


def _save_evergreen_state(topic: dict, date_slug: str) -> None:
    """仅在非 skip_push 且推送成功后写入 state/evergreen_state.json。"""
    from pathlib import Path
    path = Path("state/evergreen_state.json")
    path.parent.mkdir(parents=True, exist_ok=True)
    state = _load_json_dict(path)
    last_shown = state.get("last_shown") if isinstance(state.get("last_shown"), dict) else {}
    last_shown[topic["id"]] = date_slug
    priority_done = list(state.get("priority_done") or []) if isinstance(state.get("priority_done"), list) else []
    if topic.get("priority") and topic["id"] not in priority_done:
        priority_done.append(topic["id"])
    state["last_shown"] = last_shown
    state["priority_done"] = priority_done
    path.write_text(json.dumps(state, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8", newline="\n")


def _render_evergreen_options(options: list[dict]) -> str:
    rows: list[str] = []
    for idx, opt in enumerate(options[:4], 1):
        if not isinstance(opt, dict):
            continue
        name = (opt.get("name") or "").strip()
        verdict = (opt.get("verdict") or "").strip()
        url = _safe_url(opt.get("url", ""))
        inner = (
            f'<div class="eg-opt-main">'
            f'<span class="eg-opt-name">{idx}. {_esc(name)}</span>'
            f'<span class="eg-opt-verdict">{_esc(verdict)}</span>'
            f'</div>'
        )
        if url:
            rows.append(
                f'<a class="eg-opt" href="{_esc(url)}" rel="noopener noreferrer">{inner}'
                f'<span class="eg-opt-arrow" aria-hidden="true">↗</span></a>'
            )
        else:
            rows.append(f'<div class="eg-opt">{inner}</div>')
    return f'<div class="eg-opts">{"".join(rows)}</div>' if rows else ""


def _render_evergreen_card(topic: dict, domain_label: str, total_count: int) -> str:
    issue_no = int(topic.get("issue_no") or 0)
    issue_txt = f"经典方案 #{issue_no:02d}" if issue_no > 0 else "经典方案"
    prio_badge = '<span class="eg-badge">你来点题</span>' if topic.get("priority") else ""
    opts_html = _render_evergreen_options(topic.get("options") or [])
    lp = topic.get("lazy_pick") if isinstance(topic.get("lazy_pick"), dict) else {}
    lp_name = (lp.get("name") or "").strip()
    lp_reason = (lp.get("reason") or "").strip()
    lp_url = _safe_url(lp.get("url", ""))
    pick_html = (
        f'<div class="eg-pick">'
        f'  <div class="eg-pick-head">▍ 懒人首选 · {_esc(lp_name)}</div>'
        f'  <p>{_esc(lp_reason)}</p>'
        f'</div>'
        if lp_name and lp_reason else ""
    )
    tags_html = "".join(f'<span class="eg-tag">{_esc(tg)}</span>' for tg in (topic.get("tags") or [])[:3])
    note = (topic.get("verified_note") or "").strip()
    note_html = f'<p class="eg-note">{_esc(note)}</p>' if note else ""
    copy_btn = (
        f'<button type="button" class="action-copy" data-label="复制首选链接" data-url="{_esc(lp_url)}" aria-live="polite">复制首选链接</button>'
        if lp_url else ""
    )
    return (
        f'<section id="evergreen" class="section">'
        f'  <h2 class="section-title">经典方案 · 每日一题</h2>'
        f'  <article class="eg-card">'
        f'    <div class="card-meta">'
        f'      <div class="chips"><span class="eg-badge">{_esc(issue_txt)}</span>{prio_badge}<span class="eg-domain">{_esc(domain_label)}</span></div>'
        f'    </div>'
        f'    <h3 class="eg-title">{_esc(topic.get("title", ""))}</h3>'
        f'    {opts_html}'
        f'    {pick_html}'
        f'    <div class="eg-meta-foot">{tags_html}</div>'
        f'    {note_html}'
        f'    <div class="eg-actions">'
        f'      <a class="action-open" href="./evergreen.html">全部科普库 ({total_count}) →</a>'
        f'      {copy_btn}'
        f'    </div>'
        f'    <div class="copy-fallback"><input type="text" readonly aria-label="首选方案链接"><span>长按上方网址复制到浏览器打开</span></div>'
        f'  </article>'
        f'</section>'
    )


def _build_evergreen_html(domains: list[dict], items: list[dict], state: dict) -> str:
    """构建纯静态全量科普方案库 docs/evergreen.html（全部可浏览 + 状态徽章 + 7 域筛选 + 搜索）。"""
    domain_map = {d["id"]: d.get("label", d["id"]) for d in domains}
    last_shown = state.get("last_shown") if isinstance(state.get("last_shown"), dict) else {}
    priority_done = set(state.get("priority_done") or []) if isinstance(state.get("priority_done"), list) else set()

    def _sort_key(x: dict):
        iid = x["id"]
        shown = last_shown.get(iid, "")
        if x.get("priority") and iid not in priority_done:
            return (0, 0, int(x.get("issue_no") or 9999))
        if shown:
            return (1, -int(shown.replace("-", "") or 0), int(x.get("issue_no") or 9999))
        return (2, 0, int(x.get("issue_no") or 9999))

    ordered = sorted(items, key=_sort_key)

    domain_counts: dict[str, int] = {}
    for x in items:
        did = x.get("domain", "")
        domain_counts[did] = domain_counts.get(did, 0) + 1

    pill_btns = [f'<button type="button" class="f-pill active" data-domain="all">全部 {len(items)}</button>']
    for d in domains:
        did = d["id"]
        pill_btns.append(f'<button type="button" class="f-pill" data-domain="{_esc(did)}">{_esc(d.get("label", did))} {domain_counts.get(did, 0)}</button>')

    acc_blocks: list[str] = []
    for topic in ordered:
        iid = topic["id"]
        did = topic.get("domain", "")
        dlabel = domain_map.get(did, did)
        issue_no = int(topic.get("issue_no") or 0)
        shown = last_shown.get(iid, "")
        is_prio_pending = bool(topic.get("priority") and iid not in priority_done)
        status_key = "played" if shown else "pending"
        if is_prio_pending:
            badge_html = '<span class="eg-badge">你来点题</span>'
        elif shown:
            badge_html = f'<span class="eg-badge">已播 · {_esc(shown[5:])}</span>'
        else:
            badge_html = '<span class="eg-badge eg-badge-ghost">待轮播</span>'

        lp = topic.get("lazy_pick") if isinstance(topic.get("lazy_pick"), dict) else {}
        lp_name = (lp.get("name") or "").strip()
        lp_reason = (lp.get("reason") or "").strip()
        lp_url = _safe_url(lp.get("url", ""))
        opts_html = _render_evergreen_options(topic.get("options") or [])
        pick_html = (
            f'<div class="eg-pick"><div class="eg-pick-head">▍ 懒人首选 · {_esc(lp_name)}</div><p>{_esc(lp_reason)}</p></div>'
            if lp_name and lp_reason else ""
        )
        tags_html = "".join(f'<span class="eg-tag">{_esc(tg)}</span>' for tg in (topic.get("tags") or [])[:3])
        note = (topic.get("verified_note") or "").strip()
        note_html = f'<p class="eg-note">{_esc(note)}</p>' if note else ""
        copy_html = (
            f'<div class="eg-actions">'
            f'  <a class="action-open" href="{_esc(lp_url)}" rel="noopener noreferrer">直达首选 · {_esc(_short_domain(lp_url))} ↗</a>'
            f'  <button type="button" class="action-copy" data-label="复制链接" data-url="{_esc(lp_url)}" aria-live="polite">复制链接</button>'
            f'</div>'
            f'<div class="copy-fallback"><input type="text" readonly aria-label="首选方案链接"><span>长按上方网址复制到浏览器打开</span></div>'
            if lp_url else ""
        )
        kws = " ".join(str(k) for k in (topic.get("keywords") or []))
        opt_names = " ".join(str(o.get("name", "")) for o in (topic.get("options") or []) if isinstance(o, dict))
        q_blob = f"{topic.get('title', '')} {dlabel} {lp_name} {kws} {opt_names}".lower()
        sub_left = f"懒人首选：{lp_name}" if lp_name else dlabel

        acc_blocks.append(
            f'<details id="{_esc(iid)}" class="eg-acc" data-domain="{_esc(did)}" data-status="{status_key}" data-q="{_esc(q_blob)}">'
            f'  <summary>'
            f'    <div class="eg-acc-top"><span class="eg-domain">#{issue_no:02d} · {_esc(dlabel)}</span>{badge_html}</div>'
            f'    <div class="eg-acc-title">{_esc(topic.get("title", ""))}</div>'
            f'    <div class="eg-acc-sub"><span>{_esc(sub_left)}</span><span class="chev" aria-hidden="true">▾</span></div>'
            f'  </summary>'
            f'  <div class="eg-acc-body">{opts_html}{pick_html}<div class="eg-meta-foot">{tags_html}</div>{note_html}{copy_html}</div>'
            f'</details>'
        )

    lib_js = """
(function(){
  var qInp=document.getElementById('eg-search'),curD='all',curS='all';
  function apply(){
    var q=(qInp&&qInp.value||'').trim().toLowerCase();
    document.querySelectorAll('.eg-acc').forEach(function(el){
      var okD=curD==='all'||el.getAttribute('data-domain')===curD;
      var okS=curS==='all'||el.getAttribute('data-status')===curS;
      var okQ=!q||(el.getAttribute('data-q')||'').indexOf(q)!==-1;
      el.style.display=(okD&&okS&&okQ)?'':'none';
    });
  }
  if(qInp)qInp.addEventListener('input',apply);
  document.querySelectorAll('[data-domain].f-pill').forEach(function(b){
    b.addEventListener('click',function(){
      document.querySelectorAll('[data-domain].f-pill').forEach(function(x){x.classList.remove('active');});
      b.classList.add('active');curD=b.getAttribute('data-domain')||'all';apply();
    });
  });
  document.querySelectorAll('[data-status].f-pill').forEach(function(b){
    b.addEventListener('click',function(){
      document.querySelectorAll('[data-status].f-pill').forEach(function(x){x.classList.remove('active');});
      b.classList.add('active');curS=b.getAttribute('data-status')||'all';apply();
    });
  });
})();
"""
    return f"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<meta name="color-scheme" content="light dark">
<meta name="theme-color" content="#F6F5F0" media="(prefers-color-scheme: light)">
<meta name="theme-color" content="#161614" media="(prefers-color-scheme: dark)">
<title>经典方案库 · 今日技术</title>
<style>{_digest_css("evergreen")}</style>
</head>
<body>
  <main class="wrap">
    <header class="masthead">
      <h1 class="masthead-title">经典方案库<span class="masthead-issue">共 {len(items)} 题</span></h1>
      <a class="archive-btn" href="./index.html">回今天 →</a>
    </header>
    <input id="eg-search" class="search-box" type="search" placeholder="搜索痛点、工具名，如 NAS / 免费 / Docker…" aria-label="搜索经典方案">
    <div class="filter-strip" role="tablist" aria-label="领域筛选">{"".join(pill_btns)}</div>
    <div class="status-pills" aria-label="播报状态筛选">
      <button type="button" class="f-pill active" data-status="all">全部</button>
      <button type="button" class="f-pill" data-status="played">已播</button>
      <button type="button" class="f-pill" data-status="pending">待轮播</button>
    </div>
    <div class="eg-list">{"".join(acc_blocks)}</div>
    <footer>纯静态方案库 · 全部可直接查阅 · 2026-12 逐项联网核实</footer>
  </main>
  <script>{_digest_js()}{lib_js}</script>
</body>
</html>
"""


def _build_digest_html(
    *,
    title: str,
    date_slug: str,
    date_label: str,
    weekday: str,
    updated_hm: str,
    radar: list[dict],
    picks: list[dict],
    more: list[dict],
    source_failed: int = 0,
    source_total: int = 0,
    fault_message: str = "",
    prev_slug: str = "",
    next_slug: str = "",
    evergreen_topic: Optional[dict] = None,
    evergreen_domain_label: str = "",
    evergreen_total: int = 0,
) -> str:
    """渲染零外部依赖、暖纸/深炭双主题的移动端独立技术日报 HTML。"""
    n_radar = len(radar)
    n_picks = len(picks)
    n_total = n_radar + n_picks

    # 顶栏状态条
    eg_tail = " · 附 1 题常青" if (evergreen_topic and not fault_message) else ""
    if fault_message:
        status_html = '<span class="radar-dot" aria-hidden="true"></span><span>今日抓取或筛选异常</span>'
    elif n_total == 0:
        status_html = f'<span>今日无新玩具 · 没漏大事{eg_tail}</span>'
    else:
        read_min = "约 2 分钟" if (n_total >= 4 or n_radar > 0) else "约 90 秒"
        if n_radar > 0:
            status_html = (
                f'<span class="radar-dot" aria-hidden="true"></span>'
                f'<span>{n_radar} 条重大 · {n_picks} 个好玩 · {read_min}{eg_tail}</span>'
            )
        else:
            status_html = f'<span>{n_picks} 个好玩/能用 · 今日无大事 · {read_min}{eg_tail}</span>'

    # 主内容区
    sections: list[str] = []
    if fault_message:
        prev_btn = (
            f'<a class="btn-pill primary" href="./{_esc(prev_slug)}.html">← 先看上一期</a>'
            if prev_slug else ""
        )
        sections.append(
            f'<section class="fault-card">'
            f'  <h2 class="fault-title">今日抓取或筛选异常（不是没内容）</h2>'
            f'  <p class="fault-desc">{_esc(fault_message[:220])}</p>'
            f'  <div class="empty-actions">{prev_btn}<a class="btn-pill" href="./archive.html">全部往期</a></div>'
            f'</section>'
        )
    else:
        # Tier 1：重大发布雷达（为空时彻底不渲染 DOM）
        if radar:
            r_cards: list[str] = []
            for item in radar:
                url = _safe_url(item.get("url", ""))
                if not url:
                    continue
                domain = item.get("domain", "") or _short_domain(url)
                pub = (item.get("published") or "").strip()
                time_html = f'<span class="item-time">{_esc(pub)}</span>' if pub else ""
                summary = (item.get("summary") or "").strip()
                impact = (item.get("impact") or "").strip()
                summary_html = f'<p class="radar-summary">{_esc(summary)}</p>' if summary else ""
                impact_html = (
                    f'<dl class="kv-list"><div class="kv"><dt>影响</dt><dd>{_esc(impact)}</dd></div></dl>'
                    if impact else ""
                )
                r_cards.append(
                    f'<article class="card radar-card">'
                    f'  <div class="card-meta">'
                    f'    <div class="chips"><span class="radar-badge">重大发布</span>{_render_src_chip(item.get("source", ""))}</div>'
                    f'    {time_html}'
                    f'  </div>'
                    f'  <h3 class="card-title"><a href="{_esc(url)}" rel="noopener noreferrer">{_esc(item.get("title", ""))}</a></h3>'
                    f'  {summary_html}'
                    f'  {impact_html}'
                    f'  {_render_card_actions(url, domain)}'
                    f'</article>'
                )
            if r_cards:
                sections.append(
                    f'<section class="section">'
                    f'  <h2 class="section-title"><span class="radar-dot" aria-hidden="true"></span>重大发布雷达</h2>'
                    f'  <div class="cards">{"".join(r_cards)}</div>'
                    f'</section>'
                )

        # Tier 2：今日好玩 / 能用
        if picks:
            p_cards: list[str] = []
            for item in picks:
                url = _safe_url(item.get("url", ""))
                if not url:
                    continue
                domain = item.get("domain", "") or _short_domain(url)
                pub = (item.get("published") or "").strip()
                time_html = f'<span class="item-time">{_esc(pub)}</span>' if pub else ""
                tag_chips = [_render_src_chip(item.get("source", ""))]
                for tg in (item.get("tags") or [])[:2]:
                    cls = "tag tag-accent" if any(k in tg for k in ("自托管", "Docker", "免费", "免公网")) else "tag"
                    tag_chips.append(f'<span class="{cls}">{_esc(tg)}</span>')
                repo = (item.get("repo") or "").strip()
                repo_html = f'<p class="repo-slug">{_esc(repo)}</p>' if repo else ""
                kv_rows: list[str] = []
                if item.get("what_is_it"):
                    kv_rows.append(f'<div class="kv"><dt>是什么</dt><dd>{_esc(item["what_is_it"])}</dd></div>')
                if item.get("how_to_play"):
                    kv_rows.append(f'<div class="kv"><dt>怎么玩</dt><dd>{_esc(item["how_to_play"])}</dd></div>')
                kv_html = f'<dl class="kv-list">{"".join(kv_rows)}</dl>' if kv_rows else ""
                p_cards.append(
                    f'<article class="card">'
                    f'  <div class="card-meta">'
                    f'    <div class="chips">{"".join(tag_chips)}</div>'
                    f'    {time_html}'
                    f'  </div>'
                    f'  <h3 class="card-title"><a href="{_esc(url)}" rel="noopener noreferrer">{_esc(item.get("title", ""))}</a></h3>'
                    f'  {repo_html}'
                    f'  {kv_html}'
                    f'  {_render_card_actions(url, domain)}'
                    f'</article>'
                )
            quiet_tail = (
                f'<p class="quiet-note">今天有点安静，就这 {len(p_cards)} 个值得看。</p>'
                if len(p_cards) <= 2 and not radar else ""
            )
            sections.append(
                f'<section class="section">'
                f'  <h2 class="section-title">今日好玩 / 能用</h2>'
                f'  <div class="cards">{"".join(p_cards)}</div>'
                f'  {quiet_tail}'
                f'</section>'
            )

        # 可选折叠区：顺手看看（只放有中文简介的补充项目）
        more_rows: list[str] = []
        for item in more:
            url = _safe_url(item.get("url", ""))
            one_liner = (item.get("one_liner") or "").strip()
            if not url or not one_liner:
                continue
            label, dot_l, dot_d = _source_meta(item.get("source", ""))
            pub = (item.get("published") or "").strip()
            pub_part = f' · {_esc(pub)}' if pub else ""
            more_rows.append(
                f'<a class="more-row" href="{_esc(url)}" rel="noopener noreferrer">'
                f'  <div class="more-main">'
                f'    <div class="more-title">{_esc(item.get("title", ""))}</div>'
                f'    <div class="more-desc">{_esc(one_liner)}</div>'
                f'    <div class="more-meta" style="--dot-l:{dot_l};--dot-d:{dot_d}">'
                f'      <span class="src-dot" aria-hidden="true"></span>{_esc(label)}{pub_part}'
                f'    </div>'
                f'  </div>'
                f'  <span class="more-arrow" aria-hidden="true">↗</span>'
                f'</a>'
            )
        if more_rows:
            sections.append(
                f'<details class="more-drawer">'
                f'  <summary><span>顺手看看 · 另外 {len(more_rows)} 个有简介项目</span>'
                f'  <span class="more-count"><span class="chev" aria-hidden="true">▾</span></span></summary>'
                f'  <div class="more-list">{"".join(more_rows)}</div>'
                f'</details>'
            )

        # 全天 0 条达标空态
        if not radar and not picks and not more_rows:
            prev_btn = (
                f'<a class="btn-pill primary" href="./{_esc(prev_slug)}.html">看上一期</a>'
                if prev_slug else ""
            )
            sections.append(
                f'<div class="empty-state">'
                f'  <p>今天没淘到值得折腾的新东西，省下 3 分钟早点忙。</p>'
                f'  <div class="empty-actions">{prev_btn}<a class="btn-pill" href="./archive.html">翻往期</a></div>'
                f'</div>'
            )

        # Tier 3：经典方案 · 每日一题（静默日照常出现）
        if evergreen_topic:
            sections.append(_render_evergreen_card(evergreen_topic, evergreen_domain_label, evergreen_total))

    # 底部 48px 三栏翻页栏
    prev_cell = (
        f'<a href="./{_esc(prev_slug)}.html">← {_esc(prev_slug[5:])}</a>'
        if prev_slug else '<span class="disabled">已是最早</span>'
    )
    next_cell = (
        f'<a href="./{_esc(next_slug)}.html">{_esc(next_slug[5:])} →</a>'
        if next_slug else '<span class="disabled">已是最新</span>'
    )
    pager_html = f'<nav class="pager" aria-label="期号翻页">{prev_cell}<a href="./archive.html">全部往期</a>{next_cell}</nav>'

    # 部分源抓取失败（折叠放在页脚，绝不打断主阅读）
    warn_html = ""
    if source_failed > 0:
        total_txt = f"/{source_total}" if source_total > 0 else ""
        warn_html = (
            f'<details class="warn-drawer">'
            f'  <summary><span>⚠ {source_failed}{total_txt} 个源今天没拉到</span><span>详情 ▾</span></summary>'
            f'  <p>其余信源已正常展示；抓取超时或对方 403 通常会在次日自动恢复。</p>'
            f'</details>'
        )

    return f"""<!doctype html>
<html lang="zh-CN" data-date="{_esc(date_slug)}">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<meta name="color-scheme" content="light dark">
<meta name="theme-color" content="#F6F5F0" media="(prefers-color-scheme: light)">
<meta name="theme-color" content="#161614" media="(prefers-color-scheme: dark)">
<title>{_esc(title)}</title>
<style>{_digest_css("daily")}</style>
</head>
<body>
  <main class="wrap">
    <div id="cache-notice" class="notice" role="status">
      <span>当前可能为微信旧缓存</span>
      <a href="./index.html">刷新最新 →</a>
    </div>
    <div id="old-issue-notice" class="notice" role="status">
      <span>正在浏览 {_esc(date_label)} 往期</span>
      <a href="./index.html">回今天 →</a>
    </div>
    <header class="masthead">
      <h1 class="masthead-title">{_esc(date_label)}<span class="masthead-issue">{_esc(weekday)} · 早刊</span></h1>
      <a class="archive-btn" href="./archive.html">往期 ▸</a>
    </header>
    <div class="status-bar">{status_html}</div>
    {"".join(sections)}
    {pager_html}
    {warn_html}
    <footer>生成于 {_esc(updated_hm)} CST · 已过滤融资/算力/股价/口水战</footer>
  </main>
  <script>{_digest_js()}</script>
</body>
</html>
"""


def _build_archive_html(dates_desc: list[str], archive_meta: dict) -> str:
    """构建纯静态往期归档页 docs/archive.html（按月倒序 + 10 行原生关键词筛选）。"""
    months: dict[str, list[str]] = {}
    for slug in dates_desc:
        ym = slug[:7]
        months.setdefault(ym, []).append(slug)

    blocks: list[str] = []
    for ym, slugs in months.items():
        year, mon = ym.split("-")
        rows: list[str] = []
        for slug in slugs:
            info = archive_meta.get(slug) if isinstance(archive_meta.get(slug), dict) else {}
            wk = (info.get("weekday") or "").strip()
            has_radar = bool(info.get("has_radar"))
            kws = [str(k).strip() for k in (info.get("keywords") or []) if str(k).strip()]
            kw_str = " · ".join(kws[:3]) if kws else "查看当日精选"
            dot = '<span class="radar-dot" aria-label="含重大发布"></span>' if has_radar else ""
            search_blob = f"{slug} {wk} {kw_str}".lower()
            rows.append(
                f'<a class="arch-row" href="./{_esc(slug)}.html" data-q="{_esc(search_blob)}">'
                f'  <div class="arch-main">'
                f'    <div class="arch-date"><span>{_esc(slug[5:])}</span><span style="font-weight:400;color:var(--text-dim)">{_esc(wk)}</span>{dot}</div>'
                f'    <div class="arch-kw">{_esc(kw_str)}</div>'
                f'  </div>'
                f'  <span class="arch-chev" aria-hidden="true">›</span>'
                f'</a>'
            )
        blocks.append(
            f'<section class="arch-group">'
            f'  <h2 class="month-title">{year} 年 {int(mon)} 月</h2>'
            f'  <div class="arch-list">{"".join(rows)}</div>'
            f'</section>'
        )

    body_html = "".join(blocks) if blocks else '<div class="empty-state"><p>暂无往期归档。</p></div>'
    search_js = """
(function(){
  var inp = document.getElementById('arch-search');
  if (!inp) return;
  inp.addEventListener('input', function(){
    var q = (inp.value || '').trim().toLowerCase();
    var groups = document.querySelectorAll('.arch-group');
    groups.forEach(function(g){
      var vis = 0;
      g.querySelectorAll('.arch-row').forEach(function(r){
        var match = !q || (r.getAttribute('data-q') || '').indexOf(q) !== -1;
        r.style.display = match ? '' : 'none';
        if (match) vis++;
      });
      g.style.display = vis ? '' : 'none';
    });
  });
})();
"""
    return f"""<!doctype html>
<html lang="zh-CN">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1, viewport-fit=cover">
<meta name="color-scheme" content="light dark">
<meta name="theme-color" content="#F6F5F0" media="(prefers-color-scheme: light)">
<meta name="theme-color" content="#161614" media="(prefers-color-scheme: dark)">
<title>往期归档 · 今日技术</title>
<style>{_digest_css("archive")}</style>
</head>
<body>
  <main class="wrap">
    <header class="masthead">
      <h1 class="masthead-title">往期归档<span class="masthead-issue">共 {len(dates_desc)} 期</span></h1>
      <a class="archive-btn" href="./index.html">回今天 →</a>
    </header>
    <input id="arch-search" class="search-box" type="search" placeholder="筛选关键词，如 NAS / Docker / 免费…" aria-label="筛选往期关键词">
    {body_html}
    <footer>纯静态归档 · 零追踪</footer>
  </main>
  <script>{search_js}</script>
</body>
</html>
"""


def _build_digest_bundle(
    rss_items: Optional[list],
    ai_analysis: Any,
    report_data: Optional[Dict] = None,
) -> tuple[str, str, str, list[str], Optional[dict]]:
    """生成独立手机卡片网页（docs/index.html + YYYY-MM-DD.html + archive.html）及极简微信推送。"""
    import os
    import re as _re
    from datetime import datetime, timezone, timedelta
    from pathlib import Path

    cst = timezone(timedelta(hours=8))
    now = datetime.now(cst)
    date_slug = now.strftime("%Y-%m-%d")
    date_short = now.strftime("%m-%d")
    date_label = f"{now.month}月{now.day}日"
    weekday = _WEEKDAYS_ZH[now.weekday()]
    updated_hm = now.strftime("%H:%M")
    ts_param = now.strftime("%H%M")

    # 读取 AI 双层结构化结果
    def _attr(obj: Any, key: str, default: Any = None) -> Any:
        if obj is None:
            return default
        return obj.get(key, default) if isinstance(obj, dict) else getattr(obj, key, default)

    is_success = bool(_attr(ai_analysis, "success", False)) if ai_analysis is not None else False
    is_skipped = bool(_attr(ai_analysis, "skipped", False)) if ai_analysis is not None else True
    err_msg = str(_attr(ai_analysis, "error", "") or "").strip()

    radar = list(_attr(ai_analysis, "radar", None) or []) if is_success else []
    picks = list(_attr(ai_analysis, "picks", None) or []) if is_success else []
    more = list(_attr(ai_analysis, "more", None) or []) if is_success else []
    keywords = [str(k).strip() for k in (_attr(ai_analysis, "keywords", None) or []) if str(k).strip()] if is_success else []

    fault_message = ""
    if ai_analysis is not None and not is_success and not is_skipped:
        fault_message = err_msg or "AI 返回结果异常，已拦截损坏内容。"

    # 扫描真实存在的历史日期页（绝不盲目减 1 天导致 404）
    docs_dir = Path("docs")
    docs_dir.mkdir(parents=True, exist_ok=True)
    date_pat = _re.compile(r"^(\d{4}-\d{2}-\d{2})\.html$")
    existing_dates = sorted(
        {m.group(1) for p in docs_dir.iterdir() if p.is_file() and (m := date_pat.match(p.name))}
        | {date_slug}
    )
    idx = existing_dates.index(date_slug)
    prev_slug = existing_dates[idx - 1] if idx > 0 else ""
    next_slug = existing_dates[idx + 1] if idx < len(existing_dates) - 1 else ""

    source_failed = int((report_data or {}).get("rss_source_failed") or 0)
    source_total = int((report_data or {}).get("rss_source_total") or 0)

    # 读取常青题库并选出今日 1 题（不影响现有 RSS / AI 主流程）
    from pathlib import Path as _Path
    eg_domains, eg_items = _load_evergreen_topics()
    eg_state = _load_json_dict(_Path("state/evergreen_state.json"))
    eg_domain_map = {d["id"]: d.get("label", d["id"]) for d in eg_domains}
    eg_topic = _pick_evergreen_topic(eg_domains, eg_items, eg_state, date_slug, now.weekday())
    eg_domain_label = eg_domain_map.get(eg_topic.get("domain", ""), "") if eg_topic else ""
    eg_line = ""
    if eg_topic:
        eg_no = int(eg_topic.get("issue_no") or 0)
        prefix = f"📌 **你来点题 #{eg_no:02d}**：" if eg_topic.get("priority") else "📌 **今日一题**："
        eg_line = f"{prefix}[{eg_topic.get('title', '')}]"

    # 决定微信推送标题与预览文案
    base_url = (
        os.environ.get("DIGEST_PUBLIC_URL", "").strip()
        or "https://djbtt.github.io/tech-daily-digest/"
    ).rstrip("/")
    public_url = f"{base_url}/{date_slug}.html?v={ts_param}"

    if fault_message:
        push_title = f"⚠️ [异常] 日报失败 · {date_short}"
        short_summary = f"抓取或筛选异常（{fault_message[:32]}），点此查看"
        desp_lines = [
            f"[**→ 查看异常详情 / 往期日报**]({public_url})",
            "",
            f"错误摘要：{fault_message[:180]}",
            "",
            "---",
            f"备用直链：\n{public_url}",
        ]
    elif not radar and not picks and not more:
        push_title = f"今日静默 · {date_short}｜脚本正常无新玩具"
        if eg_topic:
            short_summary = f"今日静默｜常青一题：{(eg_topic.get('title') or '')[:20]}"
            desp_lines = [
                f"[**→ 打开今日页面 / 翻往期**]({public_url})",
                "",
                f"今天没新玩具、没漏大事；顺手留了 1 题常青方案 → [{eg_topic.get('title', '')}]({public_url}#evergreen)",
                "",
                "---",
                f"备用直链：\n{public_url}",
            ]
        else:
            short_summary = "今天没淘到值得折腾的新东西，没漏大事"
            desp_lines = [
                f"[**→ 打开今日页面 / 翻往期**]({public_url})",
                "",
                "今天没淘到值得折腾的新东西，脚本正常运行、没漏重大发布。",
                "",
                "---",
                f"备用直链：\n{public_url}",
            ]
    else:
        kw_text = " / ".join(keywords[:3]) if keywords else " / ".join(
            x.get("title", "")[:8] for x in (radar + picks)[:3] if x.get("title")
        )
        if radar:
            lead = (radar[0].get("title") or "重大发布").strip()
            if len(lead) > 14:
                for sep in ("：", ":", "，", ","):
                    if sep in lead:
                        head = lead.split(sep, 1)[0].strip()
                        if 4 <= len(head) <= 16:
                            lead = head
                            break
                if len(lead) > 14:
                    lead = lead[:13] + "…"
            suffix = f" 等{len(radar)}件" if len(radar) > 1 else ""
            push_title = f"🔴 [雷达] {lead}{suffix} · {date_short}"
            short_summary = f"重大{len(radar)}条+好玩{len(picks)}条：{kw_text}"
        else:
            push_title = f"早间折腾 · {date_short}｜{len(picks)}个好玩工具"
            short_summary = kw_text or f"{len(picks)} 个好玩/能用工具，点此阅读"

        # 链接置顶！点开微信通知大拇指立刻能戳
        desp_lines = [f"[**→ 打开今日卡片日报（约 2 分钟）**]({public_url})", ""]
        if radar:
            desp_lines.append("🔴 **重大发布**")
            for item in radar:
                t = (item.get("title") or "").strip()
                imp = (item.get("impact") or "").strip()
                line = f"- {t}" + (f"：{imp[:28]}" if imp else "")
                desp_lines.append(line)
            desp_lines.append("")
        if picks:
            desp_lines.append("🛠 **今日好玩 / 能用**")
            for item in picks[:5]:
                desp_lines.append(f"- {(item.get('title') or '').strip()}")
            desp_lines.append("")
        if eg_line:
            desp_lines.append(f"{eg_line}({public_url}#evergreen)")
            desp_lines.append("")
        desp_lines.extend([
            "---",
            "备用直链（如上方按钮点不开可长按复制）：",
            public_url,
        ])

    html_doc = _build_digest_html(
        title=f"今日技术 · {date_short}",
        date_slug=date_slug,
        date_label=date_label,
        weekday=weekday,
        updated_hm=updated_hm,
        radar=radar,
        picks=picks,
        more=more,
        source_failed=source_failed,
        source_total=source_total,
        fault_message=fault_message,
        prev_slug=prev_slug,
        next_slug=next_slug,
        evergreen_topic=eg_topic,
        evergreen_domain_label=eg_domain_label,
        evergreen_total=len(eg_items),
    )
    (docs_dir / "index.html").write_text(html_doc, encoding="utf-8", newline="\n")
    (docs_dir / f"{date_slug}.html").write_text(html_doc, encoding="utf-8", newline="\n")

    # 轻量归档索引（state/archive_meta.json + docs/archive.html）
    meta_path = Path("state/archive_meta.json")
    meta_path.parent.mkdir(parents=True, exist_ok=True)
    archive_meta = _load_json_dict(meta_path)
    archive_meta[date_slug] = {
        "weekday": weekday,
        "has_radar": bool(radar),
        "keywords": keywords[:3],
        "count": len(radar) + len(picks),
    }
    meta_path.write_text(json.dumps(archive_meta, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8", newline="\n")
    archive_html = _build_archive_html(list(reversed(existing_dates)), archive_meta)
    (docs_dir / "archive.html").write_text(archive_html, encoding="utf-8", newline="\n")

    # 独立常青科普方案库（docs/evergreen.html）
    if eg_items:
        eg_html = _build_evergreen_html(eg_domains, eg_items, eg_state)
        (docs_dir / "evergreen.html").write_text(eg_html, encoding="utf-8", newline="\n")

    delivered_urls = [
        _safe_url(item.get("url", ""))
        for item in (radar + picks + more)
        if _safe_url(item.get("url", ""))
    ]
    return push_title, "\n".join(desp_lines).strip(), short_summary[:64], delivered_urls, eg_topic


def send_to_generic_webhook(
    webhook_url: str,
    payload_template: Optional[str],
    report_data: Dict,
    report_type: str,
    update_info: Optional[Dict] = None,
    proxy_url: Optional[str] = None,
    mode: str = "daily",
    account_label: str = "",
    *,
    batch_size: int = 4000,
    batch_interval: float = 1.0,
    split_content_func: Optional[Callable] = None,
    rss_items: Optional[list] = None,
    rss_new_items: Optional[list] = None,
    ai_analysis: Any = None,
    display_regions: Optional[Dict] = None,
    standalone_data: Optional[Dict] = None,
    search_items: Optional[list] = None,
    search_new_items: Optional[list] = None,
    show_search_snippet: bool = False,
) -> bool:
    """
    生成独立手机卡片网页（docs/index.html + YYYY-MM-DD.html + archive.html）并通过通用 Webhook / Server酱推送。
    支持环境变量 SKIP_PUSH=true（仅更新网页，不发微信、不写 seen_urls.json）。
    """
    import os

    if split_content_func is None:
        raise ValueError("split_content_func is required")

    headers = {"Content-Type": "application/json"}
    proxies = {"http": proxy_url, "https": proxy_url} if proxy_url else None
    log_prefix = f"通用Webhook{account_label}" if account_label else "通用Webhook"

    # 先生成网页与归档，再决定是否跳过推送（保证 skip_push 预览照常产出网页）
    digest_title, clean_md, short_summary, delivered_urls, eg_topic = _build_digest_bundle(
        rss_items, ai_analysis, report_data=report_data
    )
    report_type = digest_title

    skip_push = os.environ.get("SKIP_PUSH", "").strip().lower() in ("1", "true", "yes")
    if skip_push:
        print(f"{log_prefix}已开启 SKIP_PUSH=true：已生成网页与科普库，跳过微信推送与状态记录 [{report_type}]")
        return True

    batches = [clean_md]
    print(f"{log_prefix}消息分为 {len(batches)} 批次发送 [{report_type}]")

    is_serverchan = "sctapi.ftqq.com" in (webhook_url or "")

    for i, batch_content in enumerate(batches, 1):
        content_size = len(batch_content.encode("utf-8"))
        print(
            f"发送{log_prefix}第 {i}/{len(batches)} 批次，大小：{content_size} 字节 [{report_type}]"
        )
        try:
            if payload_template:
                json_content = json.dumps(batch_content)[1:-1]
                json_title = json.dumps(report_type)[1:-1]
                # 先替换 {title} 再替换 {content}，避免正文含字面量 {title} 被二次替换
                payload_str = payload_template.replace("{title}", json_title).replace("{content}", json_content)
                try:
                    payload = json.loads(payload_str)
                except json.JSONDecodeError as e:
                    print(f"{log_prefix} JSON 模板解析失败: {e}")
                    payload = {"title": report_type, "desp": batch_content} if is_serverchan else {"title": report_type, "content": batch_content}
            else:
                payload = {"title": report_type, "desp": batch_content} if is_serverchan else {"title": report_type, "content": batch_content}

            if is_serverchan and isinstance(payload, dict) and "short" not in payload:
                payload["short"] = short_summary

            response = requests.post(
                webhook_url, headers=headers, json=payload, proxies=proxies, timeout=30
            )

            if not (200 <= response.status_code < 300):
                print(
                    f"{log_prefix}第 {i}/{len(batches)} 批次发送失败 [{report_type}]，状态码：{response.status_code}, 响应: {response.text}"
                )
                return False

            # Server酱 Turbo 额度耗尽/Key 错误仍返回 HTTP 200，必须校验 JSON code == 0
            if is_serverchan:
                try:
                    resp_json = response.json()
                    code = resp_json.get("code")
                    if code != 0:
                        msg = resp_json.get("message") or resp_json.get("info") or response.text
                        print(
                            f"{log_prefix} Server酱业务失败 [{report_type}]，code={code}, message={msg}"
                        )
                        return False
                except Exception as parse_err:
                    print(f"{log_prefix} Server酱响应 JSON 校验失败: {parse_err}")
                    return False

            print(f"{log_prefix}第 {i}/{len(batches)} 批次发送成功 [{report_type}]")
            if i < len(batches):
                time.sleep(batch_interval)
        except Exception as e:
            print(f"{log_prefix}第 {i}/{len(batches)} 批次发送出错 [{report_type}]：{e}")
            return False

    # 仅在非 skip_push 且推送确认成功后持久化已推送 URL 与科普题库游标
    from datetime import datetime, timezone, timedelta
    date_slug = datetime.now(timezone(timedelta(hours=8))).strftime("%Y-%m-%d")
    if delivered_urls:
        _save_seen_urls(delivered_urls, date_slug)
    if eg_topic:
        _save_evergreen_state(eg_topic, date_slug)

    print(f"{log_prefix}所有 {len(batches)} 批次发送完成 [{report_type}]")
    return True
