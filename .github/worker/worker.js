// Cloudflare Worker для пайплайна «Записки диванного архівіста».
//
// Telegram надсилає сюди кожне оновлення (вебхук). Воркер кладе його в чергу й, якщо диспетчер
// зараз не працює, запускає його в GitHub Actions. Диспетчер забирає чергу через /pending і
// після обробки підтверджує через /ack. Cron кожні 5 хвилин: запуск у момент, який
// диспетчер попросив через /due (публікація, нагадування, ранкові питання),
// двічі на добу — запобіжний запуск, і ще один, якщо в черзі лишилося необроблене.
//
// Черга — Durable Object (один на весь бот), а не KV: KV віддає застарілі дані до 60 секунд,
// через це натискання «зависали», а воркер створював зайві запуски. Поки диспетчер чекає
// (ключ live), він тримає відкритий запит /pending?wait=N і отримує натискання одразу.
//
// Токена бота тут немає: на натискання кнопки воркер відповідає тілом відповіді на вебхук.
// Секрети: TG_WEBHOOK_SECRET (перевірка, що запит від Telegram), QUEUE_SECRET (доступ
// диспетчера до черги), GITHUB_TOKEN (fine-grained, лише Actions: write для одного репозиторію).

import { DurableObject } from "cloudflare:workers";

const JSON_HEADERS = { "Content-Type": "application/json" };
const START_WINDOW = 90;  // секунд після запуску диспетчера не створюємо ще один: він сам забере чергу
const MAX_WAIT = 20;  // секунд: найдовше довге опитування
const STUCK_AFTER = 60;  // секунд: необроблене натискання старше за це — привід для запуску з cron
const MAX_RESCUES = 2;  // стільки разів поспіль cron рятує чергу, щоб помилка не запускала диспетчер вічно
const SAFETY_HOURS_UTC = [5, 17];  // запобіжні запуски (≈08:00 і 20:00 за Києвом)

const now = () => Date.now() / 1000;
const keyOf = (id) => `u:${String(id).padStart(12, "0")}`;

export class UpdateQueue extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.waiters = new Set();
    ctx.blockConcurrencyWhile(async () => {
      if (await ctx.storage.get("imported")) return;
      // Перший запуск після переходу з KV: забираємо необроблені натискання й час /due.
      const due = Number((await env.QUEUE.get("due")) || 0);
      if (due > 0) await ctx.storage.put("due", due);
      const { keys } = await env.QUEUE.list({ prefix: "u:" });
      for (const { name } of keys) {
        const value = await env.QUEUE.get(name);
        if (value) await this.store(JSON.parse(value));
      }
      await ctx.storage.put("imported", true);
    });
  }

  async store(update) {
    const key = keyOf(update.update_id);
    if (await this.ctx.storage.get(key)) return;  // Telegram повторив доставку
    const seq = ((await this.ctx.storage.get("seq")) || 0) + 1;
    await this.ctx.storage.put({ seq, [key]: { seq, at: now(), update } });
  }

  // Повертає true, якщо треба запустити диспетчер.
  async add(update) {
    await this.store(update);
    for (const wake of this.waiters) wake();
    const live = (await this.ctx.storage.get("live")) || 0;
    const starting = (await this.ctx.storage.get("starting")) || 0;
    if (live > now() || starting > now()) return false;
    await this.ctx.storage.put("starting", now() + START_WINDOW);
    return true;
  }

  async startFailed() {
    await this.ctx.storage.delete("starting");
  }

  // Натискання з порядковим номером надходження понад seq. Саме за номером, а не за update_id:
  // швидкі натискання можуть прийти не по порядку. Без нових чекає до wait секунд.
  async pending(seq, wait) {
    const fresh = async () => [...(await this.ctx.storage.list({ prefix: "u:" })).values()]
      .filter((entry) => entry.seq > seq);
    const deadline = Date.now() + Math.min(Math.max(wait, 0), MAX_WAIT) * 1000;
    let entries;
    for (;;) {
      let wake;
      const signal = new Promise((resolve) => { wake = resolve; });
      this.waiters.add(wake);  // до читання, щоб не пропустити натискання між читанням і чеканням
      let timer;
      try {
        entries = await fresh();
        const left = deadline - Date.now();
        if (entries.length || left <= 0) break;
        await Promise.race([signal, new Promise((resolve) => { timer = setTimeout(resolve, left); })]);
      } finally {
        clearTimeout(timer);
        this.waiters.delete(wake);
      }
    }
    return {
      updates: entries.map((entry) => entry.update),
      seq: entries.reduce((max, entry) => Math.max(max, entry.seq), seq),
    };
  }

  async ack(ids) {
    for (const id of ids) await this.ctx.storage.delete(keyOf(id));
    await this.ctx.storage.delete("rescues");
  }

  async setLive(until) {
    await this.ctx.storage.put("live", until);
    if (until > 0) await this.ctx.storage.delete("starting");
    else await this.ctx.storage.put("ended", now());
  }

  async setDue(at) {
    if (at > 0) await this.ctx.storage.put("due", at);
    else await this.ctx.storage.delete("due");
  }

  // Cron: чи настав час /due або в черзі лишилося те, чого диспетчер не обробив.
  async tick(safety) {
    const moment = now();
    const get = async (name) => (await this.ctx.storage.get(name)) || 0;
    const due = await get("due");
    const dueNow = due > 0 && moment >= due;
    if (dueNow) await this.ctx.storage.delete("due");
    const idle = moment > (await get("live")) && moment > (await get("starting"))
      && moment > (await get("ended")) + STUCK_AFTER;
    const rescues = await get("rescues");
    let stuck = false;
    if (idle && rescues < MAX_RESCUES) {
      const entries = [...(await this.ctx.storage.list({ prefix: "u:" })).values()];
      stuck = entries.some((entry) => moment - entry.at > STUCK_AFTER);
      if (stuck) await this.ctx.storage.put("rescues", rescues + 1);
    }
    return safety || dueNow || stuck;
  }
}

async function triggerDispatcher(env, update) {
  const response = await fetch(
    `https://api.github.com/repos/${env.GITHUB_REPO}/actions/workflows/dispatch.yml/dispatches`,
    {
      method: "POST",
      headers: {
        Authorization: `Bearer ${env.GITHUB_TOKEN}`,
        Accept: "application/vnd.github+json",
        "X-GitHub-Api-Version": "2022-11-28",
        "User-Agent": "genshorts-telegram-worker",
      },
      body: JSON.stringify({ ref: "main", inputs: { update } }),
    },
  );
  return response.status === 204;
}

const queueOf = (env) => env.UPDATES.get(env.UPDATES.idFromName("main"));
const json = (data, headers = {}) =>
  new Response(JSON.stringify(data), { headers: { ...JSON_HEADERS, ...headers } });

async function onTelegram(request, env) {
  if (request.headers.get("X-Telegram-Bot-Api-Secret-Token") !== env.TG_WEBHOOK_SECRET) {
    return new Response("forbidden", { status: 403 });
  }
  const update = await request.json();
  if (typeof update.update_id !== "number") return new Response("ok");
  const queue = queueOf(env);
  const start = await queue.add(update);
  if (start) {
    let ok = false;
    try {
      ok = await triggerDispatcher(env, JSON.stringify(update));
    } catch (error) {
      console.error("dispatch", String(error));
    }
    if (!ok) {
      // Помилка у відповіді — Telegram повторить доставку, і запуск спробуємо ще раз.
      await queue.startFailed();
      return new Response("dispatch failed", { status: 502 });
    }
  }
  if (!update.callback_query) return new Response("ok");
  // Кнопка перестає «крутитися» одразу, не чекаючи диспетчера.
  return json({
    method: "answerCallbackQuery",
    callback_query_id: update.callback_query.id,
    ...(start ? { text: "⏳ Прийняв. Запускаюся, це до пів хвилини" } : {}),
  });
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const route = `${request.method} ${url.pathname}`;
    if (route === "POST /telegram") return onTelegram(request, env);
    if (!["GET /pending", "POST /ack", "POST /live", "POST /due"].includes(route)) {
      return new Response("not found", { status: 404 });
    }
    if (request.headers.get("Authorization") !== `Bearer ${env.QUEUE_SECRET}`) {
      return new Response("forbidden", { status: 403 });
    }
    const queue = queueOf(env);

    if (route === "GET /pending") {
      const param = (name) => Number(url.searchParams.get(name)) || 0;
      const { updates, seq } = await queue.pending(param("seq"), param("wait"));
      return json(updates, { "X-Queue-Version": "3", "X-Queue-Seq": String(seq) });
    }
    const body = await request.json();
    if (route === "POST /ack") {
      await queue.ack(body.ids || []);
      return json({ deleted: (body.ids || []).length });
    }
    if (route === "POST /live") {
      // До якого моменту (unix-секунди) диспетчер забиратиме чергу; 0 — уже не забирає.
      await queue.setLive(body.until || 0);
      return json({ live: body.until || 0 });
    }
    // Найближчий момент публікації чи нагадування (unix-секунди).
    await queue.setDue(body.at || 0);
    return json({ due: body.at || 0 });
  },

  // Сама робота воркера безкоштовна; запуск Actions — лише коли є причина (див. tick).
  async scheduled(event, env, ctx) {
    const moment = new Date(event.scheduledTime);
    const safety = moment.getUTCMinutes() < 5 && SAFETY_HOURS_UTC.includes(moment.getUTCHours());
    if (await queueOf(env).tick(safety)) ctx.waitUntil(triggerDispatcher(env, ""));
  },
};
