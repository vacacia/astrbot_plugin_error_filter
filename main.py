

# region 导入
import asyncio
import copy
import functools
import inspect
import re
from typing import Any

from astrbot.api import AstrBotConfig, logger
from astrbot.api.event import AstrMessageEvent, MessageChain, filter
from astrbot.api.message_components import Plain
from astrbot.api.platform import MessageType
from astrbot.api.star import Context, Star, register
# endregion


@register(
    "astrbot_plugin_error_filter",
    "acacia",
    "Regex-based error message filter",
    "0.1.0",
)
class ErrorFilterPlugin(Star):
    # region 常量
    _FORWARD_MARKER = "[error_filter_forward]"
    _PLUGIN_NAME = "astrbot_plugin_error_filter"
    _SEND_WRAPPER_TAG = "__error_filter_send_wrapped__"
    _SEND_WRAPPER_ORIGINAL_ATTR = "__error_filter_original_send__"
    # endregion

    # region 生命周期
    def __init__(self, context: Context, config: AstrBotConfig):
        super().__init__(context)
        self.context = context
        self.config = config
        self._wrapped_event_classes: set[type] = set()
        # 热重载时 on_astrbot_loaded 可能不会立刻再触发，
        # 所以这里也安装一次包装器。
        self._install_send_wrappers()

    @filter.on_astrbot_loaded(priority=-10000)
    async def on_astrbot_loaded(self):
        self._install_send_wrappers()

    @filter.on_platform_loaded(priority=-10000)
    async def on_platform_loaded(self):
        # 平台在运行中被重载/新增时，重新扫描并补包新事件类。
        self._install_send_wrappers()

    async def terminate(self):
        self._uninstall_send_wrappers()
    # endregion

    # region 结果装饰阶段（常规回复链路）
    @filter.on_decorating_result(priority=-100)
    async def on_decorating_result(self, event: AstrMessageEvent):
        """
        插件 -> event.set_result(...) -> result_decorate stage -> on_decorating_result hook -> 最终发送
        对应hook执行点: get_handlers_by_event_type
        """
        result = event.get_result()
        if not result or not result.chain:
            return

        text = result.get_plain_text()
        if not text:
            return
        if self._FORWARD_MARKER in text:
            self._strip_forward_marker(result.chain)
            return

        matched_pattern = self._match_pattern(text)
        if not matched_pattern:
            return

        logger.info(
            "[error_filter] blocked message by pattern: %s",
            matched_pattern,
        )
        await self._forward_blocked(event, text, matched_pattern)
        event.set_result(event.make_result().stop_event())
        # stop_event() 仅影响结果装饰阶段这条管线。

    def _get_patterns(self) -> list[str]:
        raw_patterns = self.config.get("patterns", [])
        if isinstance(raw_patterns, str):
            raw_patterns = [raw_patterns]
        cleaned: list[str] = []
        for item in raw_patterns or []:
            text = str(item).strip()
            if text:
                cleaned.append(text)
        return cleaned

    def _match_pattern(self, text: str) -> str | None:
        patterns = self._get_patterns()
        if not patterns:
            return None

        for pattern in patterns:
            try:
                if re.search(pattern, text, flags=re.S):
                    return pattern
            except re.error as exc:
                logger.warning(
                    "[error_filter] invalid regex pattern: %s (%s)",
                    pattern,
                    exc,
                )
        return None

    def _strip_forward_marker(self, chain) -> None:
        for comp in chain:
            if isinstance(comp, Plain) and self._FORWARD_MARKER in comp.text:
                comp.text = comp.text.replace(self._FORWARD_MARKER, "", 1).lstrip()
                return
    # endregion

    # region 直接发送链路桥接（核心 event.send 绕过）
    """
    Agent 内部异常时，核心直接 await event.send(MessageChain().message(...))
    astrbot/core/pipeline/process_stage/method/agent_sub_stages/internal.py (line 836)
    绕过了 on_decorating_result
    """
    def _should_filter_send_event(self, event: Any) -> bool:
        # 与插件白名单路由保持一致。
        plugins_name = getattr(event, "plugins_name", None)
        if plugins_name == ["*"]:
            return True
        if isinstance(plugins_name, list):
            return self._PLUGIN_NAME in plugins_name
        return False

    async def _filter_outgoing_chain(
        self,
        event: AstrMessageEvent,
        chain: MessageChain,
    ) -> MessageChain | None:
        # 复用结果装饰阶段的同一套匹配规则。
        text = chain.get_plain_text()
        if not text:
            return chain

        if self._FORWARD_MARKER in text:
            self._strip_forward_marker(chain.chain)
            return chain

        matched_pattern = self._match_pattern(text)
        if not matched_pattern:
            return chain

        # 返回 None 表示“丢弃本次 send 调用”。
        logger.info(
            "[error_filter] blocked direct send by pattern: %s",
            matched_pattern,
        )
        await self._forward_blocked(event, text, matched_pattern)
        return None

    async def _maybe_filter_send_call(
        self,
        event_obj: AstrMessageEvent,
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> tuple[bool, tuple[Any, ...], dict[str, Any]]:
        # blocked=True 表示包装器将吞掉本次发送。
        if not self._should_filter_send_event(event_obj):
            return False, args, kwargs

        new_args = list(args)
        new_kwargs = dict(kwargs)

        message = new_kwargs.get("message")
        msg_arg_index: int | None = None
        if message is None and new_args:
            message = new_args[0]
            msg_arg_index = 0

        if not isinstance(message, MessageChain):
            return False, tuple(new_args), new_kwargs

        filtered_chain = await self._filter_outgoing_chain(event_obj, message)
        if filtered_chain is None:
            return True, tuple(new_args), new_kwargs

        if msg_arg_index is not None:
            new_args[msg_arg_index] = filtered_chain
        else:
            new_kwargs["message"] = filtered_chain
        return False, tuple(new_args), new_kwargs

    def _iter_message_event_classes(self):
        # 遍历当前已加载的平台事件子类，每个类只处理一次。
        from astrbot.core.platform.astr_message_event import AstrMessageEvent as CoreEvent

        seen: set[type] = set()
        queue: list[type] = [CoreEvent]

        while queue:
            base = queue.pop()
            for sub in base.__subclasses__():
                if sub in seen:
                    continue
                seen.add(sub)
                queue.append(sub)
                yield sub

    # region Monkey-patch send
    def _install_send_wrappers(self) -> None:
        # Monkey-patch send()，让核心直接 event.send(...) 的消息也会被过滤。
        wrapped = 0
        replaced = 0
        for event_cls in self._iter_message_event_classes():
            send_func = getattr(event_cls, "send", None)
            if not inspect.iscoroutinefunction(send_func):
                continue

            if getattr(send_func, self._SEND_WRAPPER_TAG, False):
                original_send = getattr(
                    event_cls,
                    self._SEND_WRAPPER_ORIGINAL_ATTR,
                    None,
                )
                if not inspect.iscoroutinefunction(original_send):
                    continue
                setattr(event_cls, "send", original_send)
                send_func = original_send
                replaced += 1

            @functools.wraps(send_func)
            async def wrapped_send(event_obj, *args, __orig=send_func, **kwargs):
                try:
                    blocked, next_args, next_kwargs = await self._maybe_filter_send_call(
                        event_obj,
                        args,
                        kwargs,
                    )
                except asyncio.CancelledError:
                    # 保持任务取消语义，避免吞掉取消异常。
                    raise
                except Exception:
                    # 过滤逻辑异常时回退原始发送，避免影响全局发送链路。
                    logger.warning(
                        "[error_filter] wrapped_send 过滤异常，回退原始发送。",
                        exc_info=True,
                    )
                    blocked = False
                    next_args = args
                    next_kwargs = kwargs
                if blocked:
                    return None
                return await __orig(event_obj, *next_args, **next_kwargs)

            setattr(wrapped_send, self._SEND_WRAPPER_TAG, True)
            setattr(event_cls, self._SEND_WRAPPER_ORIGINAL_ATTR, send_func)
            setattr(event_cls, "send", wrapped_send)
            self._wrapped_event_classes.add(event_cls)
            wrapped += 1

        if wrapped > 0 or replaced > 0:
            logger.info(
                "[error_filter] send wrappers installed: wrapped=%d replaced=%d",
                wrapped,
                replaced,
            )

    def _uninstall_send_wrappers(self) -> None:
        restored = 0
        for event_cls in list(self._wrapped_event_classes):
            original_send = getattr(event_cls, self._SEND_WRAPPER_ORIGINAL_ATTR, None)
            current_send = getattr(event_cls, "send", None)
            if (
                inspect.iscoroutinefunction(original_send)
                and getattr(current_send, self._SEND_WRAPPER_TAG, False)
            ):
                setattr(event_cls, "send", original_send)
                restored += 1

            if hasattr(event_cls, self._SEND_WRAPPER_ORIGINAL_ATTR):
                delattr(event_cls, self._SEND_WRAPPER_ORIGINAL_ATTR)

        self._wrapped_event_classes.clear()
        if restored > 0:
            logger.info("[error_filter] send wrappers restored: %d", restored)
    # endregion

    # region 命中消息转发
    async def _forward_blocked(
        self,
        event: AstrMessageEvent,
        text: str,
        pattern: str,
    ) -> None:
        forward_umo = str(self.config.get("forward_umo", "")).strip()
        if not forward_umo:
            return

        message = (
            f"{self._FORWARD_MARKER}[error_filter] 命中: {pattern}\n"
            f"来源: {event.unified_msg_origin}\n{text}"
        )
        chain = MessageChain([Plain(message)])

        if forward_umo == "admin":
            admins = self.context.get_config().get("admins_id", [])
            if not admins:
                logger.warning("[error_filter] 未配置管理员ID，无法转发")
                return
            for admin_id in admins:
                try:
                    session = copy.copy(event.session)
                    session.session_id = str(admin_id)
                    session.message_type = MessageType.FRIEND_MESSAGE
                    await self.context.send_message(session, chain)
                except Exception as exc:
                    logger.warning(
                        "[error_filter] 转发给 admin %s 失败: %s",
                        admin_id,
                        exc,
                    )
            return

        if ":" in forward_umo:
            try:
                await self.context.send_message(forward_umo, chain)
            except Exception as exc:
                logger.warning(
                    "[error_filter] 转发到 %s 失败: %s",
                    forward_umo,
                    exc,
                )
            return

        target_type = None
        target_id = forward_umo
        lowered = forward_umo.lower()
        if lowered.startswith(("uid:", "user:")):
            target_type = MessageType.FRIEND_MESSAGE
            target_id = forward_umo.split(":", 1)[1].strip()
        elif lowered.startswith(("gid:", "group:")):
            target_type = MessageType.GROUP_MESSAGE
            target_id = forward_umo.split(":", 1)[1].strip()
        elif forward_umo.isdigit():
            target_type = MessageType.FRIEND_MESSAGE

        if target_type and target_id:
            try:
                session = copy.copy(event.session)
                session.session_id = target_id
                session.message_type = target_type
                await self.context.send_message(session, chain)
            except Exception as exc:
                logger.warning(
                    "[error_filter] 转发到 %s 失败: %s",
                    forward_umo,
                    exc,
                )
            return

        try:
            await self.context.send_message(forward_umo, chain)
        except Exception as exc:
            logger.warning(
                "[error_filter] 转发到 %s 失败: %s",
                forward_umo,
                exc,
            )
    # endregion
