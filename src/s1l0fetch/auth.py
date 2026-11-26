"""NASA EarthData 鉴权：netrc 凭据 → datapool cookies，过期时刷新。

ASF datapool 的访问方式：带 EarthData 账号的 HTTP Basic 向 datapool URL 发起 GET，
服务端 302 到 ``urs.earthdata.nasa.gov`` 完成登录后回跳，期间下发的 cookie 即后续
下载要带的东西。这里只负责“拿到/刷新 cookies”，不做任何下载。
"""

from __future__ import annotations

import getpass
import logging
import os
import sys
from netrc import netrc

import requests

logger = logging.getLogger(__name__)

AUTH_HOST = "urs.earthdata.nasa.gov"
CONNECT_TIMEOUT = 20
READ_TIMEOUT = 120


class AuthError(Exception):
    """鉴权失败（无凭据、账号密码错误、或无权限）。"""


def _load_credentials() -> tuple[str, str]:
    """凭据来源：``~/.netrc`` → 环境变量 ``EARTHDATA_USER/PASSWORD`` → 交互输入。"""
    try:
        found = netrc().authenticators(AUTH_HOST)
        if found:
            user, _, password = found
            if user and password:
                return user, password
    except (OSError, ValueError):
        pass

    import os
    user, password = os.environ.get("EARTHDATA_USER"), os.environ.get("EARTHDATA_PASSWORD")
    if user and password:
        return user, password

    if not sys.stdin.isatty():
        raise AuthError(
            f"未找到可用凭据：请配置 ~/.netrc（machine {AUTH_HOST}）"
            f"或设置环境变量 EARTHDATA_USER / EARTHDATA_PASSWORD"
        )
    logger.info("未找到 .netrc，请手动输入 NASA EarthData 账号")
    return input("账号: "), getpass.getpass("密码: ")


def fetch_cookies(sample_url: str) -> dict:
    """对任意一个 datapool URL 走一次鉴权，返回 cookie 字典。"""
    user, password = _load_credentials()
    session = requests.Session()
    session.auth = (user, password)
    logger.info("正在向 NASA EarthData 鉴权获取 cookies ...")
    try:
        with session.get(sample_url, stream=True, allow_redirects=True,
                         timeout=(CONNECT_TIMEOUT, READ_TIMEOUT)) as resp:
            if resp.status_code in (401, 403):
                raise AuthError(f"鉴权失败或无权限 (HTTP {resp.status_code})；请检查账号密码与数据授权")
            resp.raise_for_status()
            cookies = session.cookies.get_dict()
    except AuthError:
        raise
    except Exception as exc:
        raise AuthError(f"鉴权请求异常: {type(exc).__name__}: {exc}") from exc
    finally:
        session.close()

    if not cookies:
        raise AuthError("鉴权结束但未获得任何 cookie，datapool 行为异常")
    return cookies


class Auth:
    """cookie 持有者：首次按需获取，401/403 时刷新一次。"""

    def __init__(self) -> None:
        self._cookies: dict | None = None

    @property
    def cookies(self) -> dict:
        if self._cookies is None:
            raise AuthError("尚未鉴权：请先调用 ensure(sample_url)")
        return self._cookies

    def ensure(self, sample_url: str) -> dict:
        if self._cookies is None:
            self._cookies = fetch_cookies(sample_url)
        return self._cookies

    def refresh(self, sample_url: str) -> dict:
        logger.warning("cookies 可能已过期，重新鉴权 ...")
        self._cookies = fetch_cookies(sample_url)
        return self._cookies