# -*- coding: utf-8 -*-
"""
企业微信群机器人推送（继承旧程序 wecom_notifier.py 的踩坑经验）。

关键：
  - webhook URL 校验（须含 qyapi.weixin.qq.com）
  - 未配置时降级打印，绝不崩溃
  - markdown 失败自动降级为纯文本
  - 发送失败/异常不影响主交易流程（绝不抛出）
"""
import requests


class Notifier:
    def __init__(self, webhook_url: str):
        self.webhook_url = webhook_url
        self._enabled = bool(webhook_url and "qyapi.weixin.qq.com" in webhook_url)

    @property
    def enabled(self) -> bool:
        return self._enabled

    def send_text(self, content: str) -> bool:
        if not self._enabled:
            print(f"  [通知] 未配置，跳过: {content[:50]}...")
            return False
        payload = {"msgtype": "text", "text": {"content": content}}
        try:
            resp = requests.post(self.webhook_url, json=payload, timeout=10)
            result = resp.json()
            if result.get("errcode") == 0:
                return True
            print(f"  [通知] 发送失败: {result}")
            return False
        except Exception as e:
            print(f"  [通知] 异常: {e}")
            return False

    def send_markdown(self, content: str) -> bool:
        if not self._enabled:
            print("  [通知] 未配置，跳过")
            return False
        payload = {"msgtype": "markdown", "markdown": {"content": content}}
        try:
            resp = requests.post(self.webhook_url, json=payload, timeout=10)
            result = resp.json()
            if result.get("errcode") == 0:
                return True
            # markdown 失败降级纯文本
            print(f"  [通知] markdown 失败，降级纯文本: {result}")
            return self.send_text(content)
        except Exception as e:
            print(f"  [通知] 异常: {e}")
            return False

    # ── 业务通知封装 ──
    def notify_open(self, symbol: str, direction: str, entry: float,
                    qty: float, trade_id: str):
        d = "做多 LONG" if direction == "LONG" else "做空 SHORT"
        self.send_markdown(
            f"**🟢 开仓 {symbol}**\n"
            f"方向: {d}\n"
            f"入场价: {entry:.6g} USDT\n"
            f"名义额: {qty:.2f} USDT\n"
            f"交易ID: {trade_id}"
        )

    def notify_close(self, symbol: str, direction: str, reason: str,
                     pnl: float = None):
        d = "做多 LONG" if direction == "LONG" else "做空 SHORT"
        if pnl is None:
            emoji, pnl_str, color = "⚪", "未知", "comment"
        else:
            emoji = "✅" if pnl >= 0 else "❌"
            pnl_str = f"{pnl:+.4f} USDT"
            color = "info" if pnl >= 0 else "warning"
        self.send_markdown(
            f"**{emoji} 平仓 · {symbol}**\n"
            f"方向: {d}\n"
            f"原因: {reason}\n"
            f"已实现盈亏: <font color=\"{color}\">{pnl_str}</font>"
        )

    def notify_error(self, msg: str):
        self.send_markdown(f"**⚠️ 异常**\n{msg}")
