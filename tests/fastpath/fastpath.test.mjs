// One venue, made of its real parts, taking orders while its parts are killed. Run with ./run.sh.
import assert from 'node:assert/strict'
import { execFileSync, spawn } from 'node:child_process'
import { randomInt, randomUUID } from 'node:crypto'
import { openSync } from 'node:fs'
import net from 'node:net'
import { after, before, test } from 'node:test'
import { setTimeout as sleep } from 'node:timers/promises'
import { Book } from './book.mjs'

const { WORK, DATABASE, DATABASE_PORT, KAFKA, KAFKA_PORT, ENGINE_CMD, RUNTIME_CMD } = process.env
const MARKETS = 24
const COMMANDS = 150 // for each market, half of them while intake and Kafka stay up
const PAUSE_MS = 60 // between two commands for one market, so that sending outlasts the kills

const freePort = () => new Promise((resolve) => {
  const s = net.createServer().listen(0, '127.0.0.1', () => { const { port } = s.address(); s.close(() => resolve(port)) })
})
const ports = Object.fromEntries(await Promise.all(
  ['engine', 'grpc', 'intake', 'materializer', 'projector'].map(async (name) => [name, await freePort()])))

// ---- the parts ----

const adminToken = randomUUID()

const jdbc = (schema) => `jdbc:postgresql://127.0.0.1:${DATABASE_PORT}/reef?currentSchema=${schema}`
const log = {
  STREAM_ACK_KAFKA_BOOTSTRAP_SERVERS: `localhost:${KAFKA_PORT}`,
  STREAM_ACK_PARTITION_COUNT: '4',
}
const runtime = (role, more = {}) => ({
  command: RUNTIME_CMD,
  url: `http://127.0.0.1:${ports[role] ?? ports.intake}`,
  env: {
    ...log,
    PLATFORM_RUNTIME_ROLE: role,
    PLATFORM_RUNTIME_PORT: ports[role] ?? ports.intake,
    PLATFORM_HTTP_SERVER: 'netty',
    EXTERNAL_API_COMMAND_PROCESSING_MODE: 'stream-ack',
    EXTERNAL_API_COMMAND_CAPTURE_MODE: 'disabled',
    EXTERNAL_API_ABUSE_BREAKER_MODE: 'off',
    MATCHING_ENGINE_GRPC_TARGET: `127.0.0.1:${ports.grpc}`,
    RUNTIME_PERSISTENCE: 'postgres',
    RUNTIME_POSTGRES_JDBC_URL: jdbc('runtime'),
    RUNTIME_PROJECTION_POSTGRES_JDBC_URL: jdbc('runtime'),
    RUNTIME_DB_URL: jdbc('boundary'),
    RUNTIME_DB_POOL_MAX: '8',
    RUNTIME_DB_POOL_MIN_IDLE: '1',
    ...Object.fromEntries(['RUNTIME_POSTGRES', 'RUNTIME_PROJECTION_POSTGRES', 'RUNTIME_DB']
      .flatMap((name) => [[`${name}_USER`, 'reef'], [`${name}_PASSWORD`, 'reef']])),
    ...more,
  },
})
const parts = {
  engine: {
    command: ENGINE_CMD,
    url: `http://127.0.0.1:${ports.engine}`,
    env: {
      ...log,
      MATCHING_ENGINE_ADDR: `127.0.0.1:${ports.engine}`,
      MATCHING_ENGINE_GRPC_ADDR: `127.0.0.1:${ports.grpc}`,
      MATCHING_ENGINE_ENABLE_GRPC: '1',
      MATCHING_ENGINE_DIRECT_STREAM_ENABLED: 'true',
    },
  },
  // Far more than what piles up while the engine is killed and starts again.
  intake: runtime('api', { ADMIN_API_TOKEN: adminToken, STREAM_ACK_MAX_ENGINE_LAG: '2000' }),
  materializer: runtime('materializer', { VENUE_EVENT_MATERIALIZER_ENABLED: 'true' }),
  projector: runtime('projector', {
    STREAM_ACK_PROJECTOR_ENABLED: 'true',
    STREAM_ACK_PROJECTION_EVENT_STREAM: 'REEF_VENUE_EVENTS',
    STREAM_ACK_PROJECTION_NAME: 'runtime-normalized-venue-outcomes',
    ORDER_LIFECYCLE_PROJECTOR_ENABLED: 'true',
    MARKET_DATA_PROJECTOR_ENABLED: 'true',
  }),
}

let closing = false
function start(name) {
  const part = parts[name]
  const out = openSync(`${WORK}/${name}.log`, 'a')
  part.process = spawn(part.command, { env: { PATH: process.env.PATH, JAVA_HOME: process.env.JAVA_HOME ?? '', ...part.env }, stdio: ['ignore', out, out] })
  // Docker starts a part again when it stops by itself; here that is this line.
  part.process.on('exit', () => { if (!closing) setTimeout(start, 500, name) })
}
async function healthy(name) {
  for (const until = Date.now() + 60_000; Date.now() < until; await sleep(200)) {
    if (await fetch(`${parts[name].url}/health`).then((r) => r.ok, () => false)) return
  }
  assert.fail(`${name} did not start; see ${WORK}/${name}.log`)
}
const kill = (name) => parts[name].process.kill('SIGKILL')

// ---- talking to the venue ----

const sql = (query) => execFileSync('docker', ['exec', DATABASE, 'psql', '-U', 'reef', '-d', 'reef', '-AtF', ' ', '-c', query],
  { encoding: 'utf8', maxBuffer: 1e8 }).trim().split('\n').filter(Boolean).map((line) => line.split(' '))

async function call(path, { body, headers, from = 'intake' } = {}) {
  const r = await fetch(parts[from].url + path, {
    method: body ? 'POST' : 'GET',
    headers: { 'content-type': 'application/json', 'X-Client-Id': 'fastpath', ...headers },
    body: body && JSON.stringify(body),
    signal: AbortSignal.timeout(15_000),
  })
  const text = await r.text()
  return { status: r.status, text, json: text.startsWith('{') ? JSON.parse(text) : null }
}

// Wait for something the venue does in its own time. Says what was last seen if it never comes.
async function eventually(what, check, seconds = 30) {
  let last
  for (const until = Date.now() + seconds * 1000; Date.now() < until; await sleep(250)) {
    try { return await check() } catch (e) { last = e }
  }
  throw new Error(`${what}: not so after ${seconds} s\n${last.message}`)
}

// While intake or Kafka is away, a client sends an order again, with the same key, until it is accepted.
let outage = false
const unsure = [] // where to ask about the orders whose fate intake did not know
async function insist(order, who) {
  for (const until = Date.now() + 60_000; ; await sleep(200)) {
    const r = await order().catch((e) => ({ status: 503, text: `no answer: ${e.cause ?? e}` }))
    if (r.status === 202) return
    assert.ok([429, 503].includes(r.status) && Date.now() < until, `${r.status} ${r.text}`)
    if (r.json?.code === 'COMMAND_OUTCOME_UNKNOWN') unsure.push({ url: r.json.statusUrl, who })
  }
}

const run = `run-${randomUUID()}`
// Ann sells and Bob buys, so nobody meets their own orders.
const members = ['ann', 'bob']

// Random commands for one market, one after another, and what the simple book says about each.
function market(instrumentId) {
  const book = new Book()
  const expected = new Map() // command id -> the reason for refusing it, or ''
  const pick = (list) => list[randomInt(list.length)]
  const next = () => {
    const open = [...book.resting('BUY'), ...book.resting('SELL')]
    const draw = randomInt(100)
    const quantity = randomInt(1, 20), price = randomInt(95, 106)
    const known = [...book.orders.values()]
    if (draw < 60 || known.length === 0) {
      return { route: 'submit', id: `o-${randomUUID()}`, side: pick(['BUY', 'SELL']), quantity, price, timeInForce: pick(['DAY', 'DAY', 'DAY', 'IOC']) }
    }
    // Mostly an order that is still open. Sometimes a finished one, which must be refused.
    const { id, side } = pick(open.length && randomInt(10) ? open : known)
    // And now and then somebody else's order.
    const stranger = randomInt(10) === 0
    return draw < 75 ? { route: 'cancel', id, side, stranger } : { route: 'modify', id, side, stranger, quantity, price }
  }
  const send = async (c) => {
    const [owner, other] = c.side === 'SELL' ? members : members.toReversed()
    const who = c.stranger ? other : owner, commandId = `c-${randomUUID()}`
    const body = {
      commandId, traceId: commandId, correlationId: run, actorId: who, participantId: who, accountId: `acct-${who}`,
      occurredAt: '2027-01-01T00:00:00Z', runId: run, venueSessionId: run, instrumentId, orderId: c.id,
      ...(c.route === 'cancel' ? { reason: 'test' } : { quantityUnits: String(c.quantity), limitPrice: String(c.price) }),
      ...(c.route === 'submit' ? { side: c.side, orderType: 'LIMIT', currency: 'USD', timeInForce: c.timeInForce } : {}),
    }
    const order = () => call(`/api/v1/orders/${c.route}`, { body, headers: { 'Idempotency-Key': commandId } })
    if (outage) await insist(order, who)
    else {
      const r = await order()
      assert.equal(r.status, 202, r.text)
    }
    expected.set(commandId, c.stranger ? 'ORDER_CONTEXT_MISMATCH' : book[c.route](c))
  }
  return { instrumentId, book, expected, send, trade: async (count) => {
    for (let i = 0; i < count; i++) { await send(next()); await sleep(PAUSE_MS) }
  } }
}

const markets = Array.from({ length: MARKETS }, (_, i) => market(`FP${i}`))
const sweep = market('SWEEP')

before(async () => {
  for (const name of Object.keys(parts)) start(name)
  await Promise.all(Object.keys(parts).map(healthy))
  const seed = async (path, body) => {
    const r = await call(`/admin/v1${path}`, { body, headers: { Authorization: `Bearer ${adminToken}` } })
    assert.equal(r.status, 200, `${path}: ${r.text}`)
  }
  for (const { instrumentId } of [...markets, sweep]) await seed('/reference/instruments', { instrumentId, symbol: instrumentId, currency: 'USD' })
  await seed('/auth/roles', { roleId: 'trader', permissions: 'order.submit,order.cancel,order.modify' })
  for (const who of members) {
    await seed('/reference/participants', { participantId: who, name: who })
    await seed('/reference/accounts', { accountId: `acct-${who}`, participantId: who })
    await seed('/auth/actor-roles', { actorId: who, roleId: 'trader' })
  }
})
after(() => { closing = true; for (const name of Object.keys(parts)) kill(name) })

const submit = (side, quantity, price) => ({ route: 'submit', id: `o-${randomUUID()}`, side, quantity, price, timeInForce: 'DAY' })

// Every command that was accepted has one result, and it is the right one.
async function resultsAreRight() {
  const outcomes = 'FROM runtime.canonical_command_outcomes'
  const expected = new Map([...markets, sweep].flatMap((m) => [...m.expected]))
  await eventually('every command has a stored result', () => {
    const [[stored]] = sql(`SELECT count(*) ${outcomes}`)
    assert.equal(Number(stored), expected.size)
  })
  const results = sql(`SELECT command_id, result_status, reject_code ${outcomes}`)
  assert.deepEqual(new Map(results.map(([id, , code]) => [id, code ?? ''])), expected)
}

// The member's view of every order, every trade and the depth of a market agree with the simple book.
async function viewsAreRight({ instrumentId, book }) {
  await eventually(`the views of ${instrumentId} are right`, async () => {
    const shown = new Map(), fills = []
    for (const who of members) {
      const headers = { 'X-Actor-Id': who, 'X-Participant-Id': who }
      const query = `participantId=${who}&instrumentId=${instrumentId}&limit=500`
      const { json: { orders } } = await call(`/api/v1/orders/history?${query}`, { headers })
      for (const o of orders) {
        shown.set(o.orderId, { id: o.orderId, side: o.side, price: +o.limitPrice, remaining: +o.remainingQuantityUnits, status: o.status })
      }
      fills.push(...(await call(`/api/v1/orders/fills?${query}`, { headers })).json.fills)
    }
    assert.deepEqual(shown, new Map([...book.orders].map(([id, o]) => [id, book.view(o)])))
    const line = (...parts) => parts.join(' ')
    assert.deepEqual(
      fills.map((f) => line(f.orderId, f.quantityUnits, f.executionPrice)).sort(),
      book.trades.flatMap((t) => [line(t.buy, t.quantity, t.price), line(t.sell, t.quantity, t.price)]).sort())
    // A market without open orders is answered with 404.
    const { depth } = (await call(`/api/v1/market-data/depth/${instrumentId}?levels=50`)).json
    const levels = (side) => (side ?? []).map((l) => [+l.price, +l.quantity])
    assert.deepEqual([levels(depth?.bidLevels), levels(depth?.askLevels)], [book.levels('BUY'), book.levels('SELL')])
  })
}

test('orders are matched once, stored and shown, though Kafka and every part were killed on the way', async () => {
  const tradeWhile = async (steps) => {
    let sending = true
    const trading = Promise.all(markets.map((m) => m.trade(COMMANDS / 2))).finally(() => { sending = false })
    for (const step of steps) {
      await sleep(1300)
      assert.ok(sending, 'sending finished before every part was killed; send for longer')
      await step()
    }
    await trading
  }
  await tradeWhile(['engine', 'materializer', 'projector'].map((name) => () => kill(name)))
  outage = true
  await tradeWhile([
    async () => {
      execFileSync('docker', ['kill', KAFKA], { stdio: 'ignore' })
      await eventually('intake says that it does not know', () => assert.ok(unsure.length > 0))
      execFileSync('docker', ['start', KAFKA], { stdio: 'ignore' })
    },
    () => kill('intake'),
  ])
  outage = false

  await resultsAreRight()
  for (const m of markets) await viewsAreRight(m)
  for (const { url, who } of unsure) {
    const { text, json } = await call(url, { headers: { 'X-Actor-Id': who, 'X-Participant-Id': who } })
    assert.ok(['COMPLETED', 'REJECTED'].includes(json?.status), text)
  }
})

test('one order id in two partitions is two orders, and stays two when the engine starts again', async () => {
  const partitionOf = new Map(sql('SELECT DISTINCT instrument_id, partition_id FROM runtime.canonical_command_outcomes'))
  const one = markets[0], other = markets.find((m) => partitionOf.get(m.instrumentId) !== partitionOf.get(one.instrumentId))
  // Too dear to trade with anybody.
  const order = { ...submit('SELL', 3, 500), id: 'o-shared' }
  for (const [i, m] of [one, other, one, other].entries()) await m.send({ ...order, quantity: 3 + i }) // each refuses its second
  await resultsAreRight()
  kill('engine')
  await one.send({ ...order, route: 'modify', quantity: 9, price: 490 })
  await other.send({ ...order, route: 'cancel' })
  await other.send({ ...order, route: 'modify', quantity: 9 })
  await resultsAreRight()
  for (const m of [one, other]) await viewsAreRight(m)
})

test('one order can trade with two thousand others', async () => {
  const sells = Array.from({ length: 2000 }, () => submit('SELL', 1, 100))
  const senders = Array.from({ length: 40 }, async () => { while (sells.length) await sweep.send(sells.pop()) })
  await Promise.all(senders)
  const buy = submit('BUY', 2000, 100)
  await sweep.send(buy)
  await resultsAreRight()
  await eventually('all its trades are stored', () => {
    assert.deepEqual(sql(`SELECT count(*) FROM runtime.trades WHERE buy_order_id = '${buy.id}'`), [['2000']])
  })
})

test('intake refuses orders while the engine is too far behind, and takes them again after', async () => {
  parts.engine.process.kill('SIGSTOP')
  let refused
  await Promise.all(Array.from({ length: 40 }, async () => {
    while (!refused) await sweep.send(submit('SELL', 1, 100)).catch((e) => { refused = e })
  }))
  parts.engine.process.kill('SIGCONT')
  assert.match(refused.message, /STREAM_COMMAND_ENGINE_BACKPRESSURE/)
  await eventually('intake takes orders again', () => sweep.send(submit('SELL', 1, 100)))
  await resultsAreRight()
})

test('a broken record in the log holds up nothing', async () => {
  const good = { commandId: 'bad', traceId: 't', correlationId: 'c', actorId: 'ann', occurredAt: '2027-01-01T00:00:00Z', orderId: 'bad',
    runId: run, venueSessionId: run, instrumentId: 'SWEEP', participantId: 'ann', accountId: 'acct-ann', side: 'SELL', orderType: 'LIMIT',
    quantityUnits: '1', limitPrice: '1', currency: 'USD', timeInForce: 'DAY' }
  const broken = [
    ['SubmitOrder', { ...good, orderId: 'bad\0' }], ['SubmitOrder', { ...good, commandId: '\0' }], ['SubmitOrder', { ...good, orderId: 'x'.repeat(6000) }],
    ['SubmitOrder', { ...good, commandId: 'y'.repeat(6000) }], ['SubmitOrder', { ...good, quantityUnits: 7 }], ['SubmitOrder', 'not json'],
    ['SubmitOrder', { ...good, commandId: undefined }], ['CancelOrder', { ...good, reason: '\0' }], ['ModifyOrder', {}], ['Dance', good],
  ]
  // Intake lets none of the readable ones in.
  for (const [type, body] of broken.slice(0, 5)) {
    const r = await call('/api/v1/orders/submit', { body, headers: { 'Idempotency-Key': randomUUID() } })
    assert.equal(r.status, 400, `${type} ${JSON.stringify(body).slice(0, 200)}: ${r.text}`)
  }
  // So write them to the log directly, often enough to reach every partition.
  const records = Array.from({ length: 10 }, () => broken).flat().map(([type, body]) =>
    `reef-stream-subject:reef.cmd.v1.p00.${run}.SWEEP.${type}\t${typeof body === 'string' ? body : JSON.stringify(body)}\n`)
  execFileSync('docker', ['exec', '-i', KAFKA, '/opt/kafka/bin/kafka-console-producer.sh', '--bootstrap-server', 'localhost:9092',
    '--topic', 'REEF_COMMANDS', '--reader-property', 'parse.headers=true', '--command-property',
    'partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner'], { input: records.join(''), stdio: ['pipe', 'ignore', 'pipe'] })
  for (const market of markets) await market.trade(1)
  await eventually('orders after the broken records are matched and stored', () => {
    const wanted = new Set(markets.flatMap((market) => [...market.expected.keys()]))
    const [[stored]] = sql(`SELECT count(*) FROM runtime.canonical_command_outcomes WHERE instrument_id LIKE 'FP%'`)
    assert.equal(Number(stored), wanted.size)
  })
  for (const m of markets) await viewsAreRight(m)
  assert.deepEqual(sql("SELECT DISTINCT event_type FROM runtime.runtime_events WHERE order_id = ''"), [['OrderRejected']])
})

test('orders reach the engine through Kafka only', async () => {
  const order = { commandId: 'side-door', orderId: 'side-door' }
  for (const route of ['submit', 'cancel', 'modify']) {
    assert.equal((await call(`/orders/${route}`, { body: order, from: 'engine' })).status, 404, route)
  }
  await assert.rejects(new Promise((resolve, reject) => {
    const s = net.connect(ports.grpc, '127.0.0.1', () => { s.destroy(); resolve() }).on('error', reject)
  }), { code: 'ECONNREFUSED' })
})

test('the log holds one result for each command', () => {
  // The engine's own word, before storing has had a chance to hide or mend anything.
  const log = execFileSync('docker', ['exec', KAFKA, '/opt/kafka/bin/kafka-console-consumer.sh', '--bootstrap-server', 'localhost:9092',
    '--topic', 'REEF_VENUE_EVENTS', '--from-beginning', '--isolation-level', 'read_committed', '--timeout-ms', '5000'],
  { encoding: 'utf8', maxBuffer: 1e9, stdio: ['ignore', 'pipe', 'ignore'] })
  const batches = log.split('\n').filter(Boolean).map((batch) => JSON.parse(batch))
  const failedIn = new Set(batches.filter((b) => b.outcomes.some((o) => o.status === 'failed')).map((b) => b.partition))
  assert.equal(failedIn.size, 4, 'the broken records did not reach every partition')
  // An order that was sent again may be in the log twice. The second copy is recognised and refused.
  const results = batches.flatMap((b) => b.outcomes).filter((o) => o.commandId.startsWith('c-') && o.result?.rejected?.code !== 'DUPLICATE_COMMAND')
    .map((o) => o.commandId)
  assert.ok(results.length >= MARKETS * COMMANDS, `only ${results.length} results`)
  assert.equal(new Set(results).size, results.length)
})
