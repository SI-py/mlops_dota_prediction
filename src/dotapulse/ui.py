"""Streamlit reads only the local API; source polling belongs to the worker."""

from datetime import UTC, datetime
from uuid import uuid4

import altair as alt
import pandas as pd
import requests
import streamlit as st

from dotapulse.config import Settings

SETTINGS = Settings.from_env()
API_URL = SETTINGS.api_url.rstrip("/")
BASELINE = "Базовая частота побед Radiant"


def api(path, *, method="GET", **kwargs):
    response = requests.request(method, f"{API_URL}{path}", timeout=(2, 5), **kwargs)
    response.raise_for_status()
    return response.json()


def game_clock(seconds):
    if seconds is None:
        return "неизвестно"
    seconds = int(seconds)
    return f"{'−' if seconds < 0 else ''}{abs(seconds) // 60}:{abs(seconds) % 60:02d}"


def render_probability(decision, *, historical=False):
    decision = decision or {}
    probability = decision.get("probability_radiant")
    kind = decision.get("model_kind") or "unknown"
    is_baseline = "baseline" in kind.lower() or "prior" in kind.lower()
    if is_baseline:
        st.caption(
            BASELINE
            + ": частота исходов обучающей выборки. Не оценивает силу драфта или изменение хода игры."
        )
    if decision.get("model_validation_status") == "EXPERIMENTAL":
        st.caption(
            "Экспериментальная модель по драфту. Оценивает состав героев; счёт, золото и события "
            "матча не меняют этот прогноз. Проверка на будущих матчах ещё не завершена."
        )
    support, minimum = decision.get("support_matches"), decision.get("minimum_serving_support")
    if support is not None:
        support_text = f"Обучающая выборка: {support} завершённых матчей."
        if minimum is not None:
            support_text += f" Минимум для публикации оценки: {minimum}."
        st.caption(support_text)
    if probability is None:
        reason = decision.get("reason") or "ожидается обработка наблюдения"
        if reason == "insufficient_cohort_support":
            reason = (
                "недостаточно завершённых матчей подходящего режима (insufficient_cohort_support)"
            )
        st.info("Текущая оценка недоступна: " + str(reason))
        return
    label = BASELINE if is_baseline else "Оценка победы Radiant"
    if historical:
        label = "Последняя доступная оценка · " + label
    st.metric(label, f"{probability:.1%}")
    st.caption(
        f"Тип модели: {kind} · решение: {decision.get('prediction_status', '—')} · последовательность: {decision.get('session_seq', '—')}"
    )


def history_chart(items):
    # Separate lines at unavailable decisions and gaps; never interpolate missing observations.
    rows = []
    segment = 0
    previous_time = None
    for item in items:
        time_s, probability = item.get("game_time_s"), item.get("probability_radiant")
        if time_s is None or probability is None:
            segment += 1
            previous_time = None
            continue
        if previous_time is not None and (time_s <= previous_time or time_s - previous_time > 120):
            segment += 1
        rows.append(
            {
                "Игровая минута": time_s / 60,
                "Вероятность Radiant": probability,
                "Отрезок": str(segment),
                "Решение": item.get("session_seq"),
            }
        )
        previous_time = time_s
    if not rows:
        st.info("Пока нет сохранённых вероятностей с известным игровым временем.")
        return
    chart = (
        alt.Chart(pd.DataFrame(rows))
        .mark_line(point=True)
        .encode(
            x=alt.X("Игровая минута:Q"),
            y=alt.Y(
                "Вероятность Radiant:Q", scale=alt.Scale(domain=[0, 1]), axis=alt.Axis(format="%")
            ),
            detail="Отрезок:N",
            tooltip=[
                "Игровая минута:Q",
                alt.Tooltip("Вероятность Radiant:Q", format=".1%"),
                "Решение:Q",
            ],
        )
    )
    st.altair_chart(chart, width="stretch")
    st.caption(
        "Точки — сохранённые наблюдения. Пропуски решений и интервалы более двух игровых минут разрывают линию; история до подключения не восстанавливается."
    )


def score_history_chart(items):
    """Plot source snapshots, including those for which the model withheld a score."""
    rows = []
    for team, field in [("Radiant", "radiant_score"), ("Dire", "dire_score")]:
        previous_time = None
        segment = 0
        for item in items:
            time_s = item.get("game_time_s")
            value = (item.get("observed_state") or {}).get(field)
            if time_s is None or value is None:
                segment += 1
                previous_time = None
                continue
            if previous_time is not None and (
                time_s <= previous_time or time_s - previous_time > 120
            ):
                segment += 1
            rows.append(
                {
                    "Игровая минута": time_s / 60,
                    "Счёт": value,
                    "Команда": team,
                    "Отрезок": f"{team}-{segment}",
                    "Наблюдение": item.get("session_seq"),
                }
            )
            previous_time = time_s
    if not rows:
        st.info("Пока нет сохранённых наблюдений счёта с известным игровым временем.")
        return
    first_time = round(min(row["Игровая минута"] for row in rows) * 60)
    last_time = round(max(row["Игровая минута"] for row in rows) * 60)
    st.caption(
        f"Сохранённый интервал: игровое время {game_clock(first_time)}–{game_clock(last_time)}."
    )
    chart = (
        alt.Chart(pd.DataFrame(rows))
        .mark_line(point=True)
        .encode(
            x=alt.X("Игровая минута:Q"),
            y=alt.Y("Счёт:Q", scale=alt.Scale(zero=True), axis=alt.Axis(tickMinStep=1)),
            color=alt.Color(
                "Команда:N",
                scale=alt.Scale(domain=["Radiant", "Dire"], range=["#2e9d74", "#e56b6f"]),
            ),
            detail="Отрезок:N",
            tooltip=["Игровая минута:Q", "Команда:N", "Счёт:Q", "Наблюдение:Q"],
        )
    )
    st.altair_chart(chart, width="stretch")
    st.caption(
        "Счёт в реально полученных снимках источника. Линии соединяют соседние наблюдения, "
        "но не восстанавливают время отдельных убийств. Пропуски счёта, возврат игрового времени "
        "и интервалы более двух игровых минут разрывают линию; до первого снимка данных нет."
    )


def render_session(session_id):
    session = api(f"/v1/analysis-sessions/{session_id}")
    history = api(f"/v1/analysis-sessions/{session_id}/predictions", params={"limit": 1000})
    st.subheader(f"Матч {session.get('source_match_id') or 'без подтверждённого ID'}")
    mode = session.get("source_mode", "UNKNOWN")
    if mode == "SYNTHETIC_DEMO":
        st.warning(
            "СИНТЕТИЧЕСКОЕ ДЕМО · Вымышленные наблюдения, не реальная текущая или архивная игра."
        )
    st.caption(f"Источник: {mode} · сессия: {session_id} · статус: {session.get('status', '—')}")
    if session.get("outcome_status") == "CONFIRMED" and isinstance(
        session.get("radiant_win"), bool
    ):
        winner = "Radiant" if session["radiant_win"] else "Dire"
        st.success(f"Подтверждённый результат: победа {winner}.")
    elif mode == "LIVE_POLL":
        st.caption(
            "Результат не подтверждён. Исчезновение матча из live-каталога не означает завершение или победу команды."
        )
    age = session.get("source_age_s")
    if age is None:
        st.warning("Возраст исходных данных неизвестен.")
    elif age > SETTINGS.stale_seconds:
        st.warning(
            f"Исходные данные устарели: {age:.0f} с. Оценка относится к последнему обработанному наблюдению."
        )
    else:
        st.caption(f"Возраст исходных данных: {age:.0f} с")
    st.caption(
        f"Время источника: {session.get('source_updated_at') or 'неизвестно'} · получение: {session.get('received_at') or 'неизвестно'}"
    )
    data = session.get("data") or {}
    left, middle, right = st.columns(3)
    left.metric("Игровое время", game_clock(session.get("game_time_s")))
    middle.metric(
        "Счёт Radiant", data.get("radiant_score") if data.get("radiant_score") is not None else "—"
    )
    right.metric("Счёт Dire", data.get("dire_score") if data.get("dire_score") is not None else "—")
    radiant, dire = st.columns(2)
    players = data.get("players") or []
    for team, column, name in [(0, radiant, "Radiant"), (1, dire, "Dire")]:
        roster = [p for p in players if p.get("team") == team]
        column.markdown(f"**{name} · состав**")
        column.write(
            " · ".join(f"Герой #{p['hero_id']}" for p in roster) if roster else "Состав недоступен"
        )
    st.caption(
        f"Режим источника: {data.get('game_mode', 'неизвестно')} · тип лобби: {data.get('lobby_type', 'неизвестно')}"
    )
    if data.get("radiant_lead_raw") is not None:
        st.caption(
            f"Показатель преимущества источника: {data['radiant_lead_raw']}. Семантика не подтверждена; это не оценка золота или импульса игры."
        )
    current = history.get("current_decision") or session.get("current_decision")
    render_probability(current)
    previous = history.get("last_available_prediction") or session.get("last_available_prediction")
    if (not current or current.get("probability_radiant") is None) and previous:
        with st.expander("Предыдущая доступная оценка — не текущее решение"):
            render_probability(previous, historical=True)
    st.caption(
        f"Закреплённая модель: {session.get('model_release_id') or 'не назначена'} · мета: {session.get('meta_snapshot_id') or 'не назначена'}"
    )
    if session.get("eligibility_reason"):
        st.info(str(session["eligibility_reason"]))
    st.subheader("Наблюдаемая история счёта")
    score_history_chart(history.get("items", []))
    st.subheader("История оценок модели")
    history_chart(history.get("items", []))
    if len(history.get("items", [])) >= 1000:
        st.caption(
            "Показана первая страница истории, до 1000 решений. Полная история доступна через API с after_sequence."
        )
    with st.expander("Составы и доступные поля источника"):
        st.json(data)
    with st.expander("Решения обработки, включая пропуски"):
        st.dataframe(pd.DataFrame(history.get("items", [])), width="stretch")


@st.fragment(run_every="5s")
def panel(mode):
    try:
        system = api("/v1/system")
        active = system.get("active_model") or {}
        if (active.get("serving_gate") or {}).get("status") == "EXPERIMENTAL":
            support = (active.get("support") or {}).get("matches", "—")
            st.info(
                f"Активна экспериментальная модель по драфту · {support:,} обучающих матчей. "
                "Применяется к новым подходящим сессиям; существующие сохраняют закреплённую модель."
                if isinstance(support, int) else "Активна экспериментальная модель по драфту."
            )
        collector = next(
            (h for h in system.get("heartbeats", []) if h.get("role") == "collector"), None
        )
        if mode == "LIVE_POLL":
            heartbeat_age = None
            if collector and collector.get("updated_at"):
                try:
                    heartbeat_age = (
                        datetime.now(UTC) - datetime.fromisoformat(collector["updated_at"])
                    ).total_seconds()
                except (ValueError, TypeError):
                    pass
            if not collector or heartbeat_age is None:
                st.warning(
                    "Нет подтверждённого heartbeat live-сборщика. Состояние внешнего источника неизвестно."
                )
            elif collector.get("status") != "ok" or heartbeat_age > SETTINGS.stale_seconds:
                st.warning(
                    "Live-сборщик недоступен, отключён или работает с ошибками. Данные могут быть устаревшими; автоматического перехода в демо нет."
                )
                st.caption(str(collector.get("detail") or "Проверьте системную диагностику."))
        with st.expander("Системная диагностика"):
            st.json(system)
        if mode == "LIVE_POLL":
            catalog = api("/v1/live/catalog")
            with st.expander("Каталог OpenDota /live", expanded=True):
                if catalog["items"]:
                    st.dataframe(pd.DataFrame(catalog["items"]), width="stretch")
                else:
                    st.info(
                        "Каталог пуст. Источник может быть недоступен или ещё не опрошен; это не подтверждает отсутствие текущих игр."
                    )
                if catalog.get("next_cursor") is not None:
                    st.caption("Показаны первые 100 записей каталога.")
        result = api("/v1/analysis-sessions", params={"source_mode": mode})
        sessions = result["items"]
        if result.get("next_cursor") is not None:
            st.caption("Показаны первые 100 сессий; остальные доступны через API.")
        if not sessions:
            st.info(
                "Нет сессий этого режима. Для автономной проверки явно запустите синтетическое демо."
            )
            return
        names = {
            s[
                "analysis_session_id"
            ]: f"{s.get('source_match_id') or 'Demo'} · {s.get('status', '—')} · {s['analysis_session_id']}"
            for s in sessions
        }
        key = f"selected_{mode}"
        if st.session_state.get(key) not in names:
            st.session_state[key] = next(iter(names))
        selected = st.selectbox(
            "Сессия наблюдения", options=list(names), format_func=names.get, key=key
        )
        render_session(selected)
    except (requests.RequestException, ValueError, KeyError) as exc:
        st.error(
            "API недоступен или вернул некорректный ответ. Актуальность данных не подтверждена. Автоматического перехода в демо нет."
        )
        st.caption(type(exc).__name__)


def main():
    st.set_page_config(page_title="DotaPulse", page_icon="◈", layout="wide")
    st.title("DotaPulse")
    st.caption("Текущие матчи · наблюдения источника · воспроизводимые решения модели")
    with st.sidebar:
        mode = st.radio(
            "Источник",
            ["LIVE_POLL", "SYNTHETIC_DEMO"],
            format_func=lambda value: (
                "Реальные live-матчи" if value == "LIVE_POLL" else "Синтетическое демо (offline)"
            ),
        )
        st.caption("Демо работает без OpenDota, но требует локальные API, PostgreSQL и Kafka.")
        if mode == "SYNTHETIC_DEMO" and st.button("Создать синтетический сценарий", type="primary"):
            # Preserve key after uncertain network results; retries cannot create a second scenario.
            key = st.session_state.setdefault("demo_request_key", str(uuid4()))
            try:
                result = api("/v1/demos", method="POST", headers={"Idempotency-Key": key})
                st.session_state.pop("demo_request_key", None)
                if result.get("analysis_session_id"):
                    st.session_state["selected_SYNTHETIC_DEMO"] = result["analysis_session_id"]
                st.success(
                    "Синтетический сценарий принят. Новая сессия появится в списке после первой обработки; выберите её в списке сессий."
                )
            except (requests.RequestException, ValueError):
                st.error(
                    "Не удалось подтвердить создание. Повторный клик безопасно использует тот же ключ."
                )
        st.caption(
            "Панель опрашивает локальный API каждые 5 секунд. Live-сборщик работает отдельно; пустая история не дополняется вымышленными событиями."
        )
        st.markdown(
            "[Эксперименты MLflow](http://localhost:5008) · [Задачи Airflow](http://localhost:8088)"
        )
    panel(mode)


if __name__ == "__main__":
    main()
