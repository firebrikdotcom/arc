import { test, expect } from '@playwright/test';
import net from 'node:net';
const baseURL = process.env.ARC_SECURITY_URL || 'http://127.0.0.1:18764';
async function reset(request) {
  for (const name of ['alice','bob']) expect((await request.post(`/fixture/change/${name}/reset`)).status()).toBe(204);
}
test.beforeEach(async ({request}) => { await reset(request); });
for (const change of ['remove-role', 'disable']) {
  test(`browser session revoked after ${change} and remains revoked after restoration`, async ({ page, context, request }) => {
    const login = await (await page.goto('/fixture/login/alice')).json();
    const saved = await context.cookies();
    expect(saved.some(c => c.httpOnly)).toBe(true);
    expect((await page.goto('/browser/admin')).url()).toBe(`${baseURL}/browser/admin`);
    expect((await request.post(`/fixture/change/alice/${change}`)).status()).toBe(204);
    expect((await page.request.get('/ws', {headers:{Origin:'http://127.0.0.1:18764'}})).status()).toBe(401);
    expect((await request.get('/api/admin', {headers:{Authorization:`Bearer ${login.token}`}})).status()).toBe(403);
    await page.goto('/browser/admin');
    await expect(page).toHaveURL(/\/signin$/);
    await request.post('/fixture/change/alice/reset');
    await context.addCookies(saved);
    await page.goto('/browser/admin');
    await expect(page).toHaveURL(/\/signin$/);
    await context.addCookies(saved);
    await page.goto('/resources');
    await expect(page).toHaveURL(/\/signin$/);
    await page.goto('/fixture/login/alice');
    expect((await page.goto('/browser/admin')).url()).toBe(`${baseURL}/browser/admin`);
  });
}
test('logout revokes saved cookies and preserves another valid session', async ({page, context, browser}) => {
  const other = await browser.newContext({baseURL});
  try {
    const second = await other.newPage();
    await second.goto('/fixture/login/alice');
    await page.goto('/fixture/login/alice');
    const saved = await context.cookies();
    expect(saved.some(c => c.httpOnly)).toBe(true);
    expect((await page.request.post('/fixture/logout')).status()).toBe(204);
    await context.addCookies(saved);
    await page.goto('/browser/admin');
    await expect(page).toHaveURL(/\/signin$/);
    expect((await second.goto('/browser/admin')).url()).toBe(`${baseURL}/browser/admin`);
  } finally { await other.close(); }
});
test('idle expiration durably revokes even an earlier non-expired cookie', async ({page, context}) => {
  await page.goto('/fixture/login/alice');
  const saved = await context.cookies();
  await page.request.post('/fixture/expire');
  await page.goto('/browser/admin');
  await expect(page).toHaveURL(/\/signin\?reason=idle$/);
  await context.addCookies(saved);
  await page.goto('/browser/admin');
  await expect(page).toHaveURL(/\/signin$/);
  await page.goto('/fixture/login/alice');
  expect((await page.goto('/resources')).url()).toBe(`${baseURL}/resources`);
});
test('store outage denies browser access and logout, then recovers', async ({page, request}) => {
  await page.goto('/fixture/login/alice');
  await request.post('/fixture/outage/on');
  try {
    expect((await page.goto('/browser/admin')).status()).toBe(503);
    await expect(page.locator('body')).toContainText('Authentication is temporarily unavailable.');
    expect((await page.request.get('/ws', {headers:{Origin:'http://127.0.0.1:18764'}})).status()).toBe(503);
    expect((await page.goto('/resources')).status()).toBe(503);
    expect((await page.request.post('/fixture/logout')).status()).toBe(503);
  } finally { await request.post('/fixture/outage/off'); }
  expect((await page.goto('/browser/admin')).url()).toBe(`${baseURL}/browser/admin`);
});
test('real HTTP rejects replay and does not let a cookie override a JWT actor', async ({request, playwright}) => {
  const client = await playwright.request.newContext({baseURL});
  try {
    const alice = await (await client.get('/fixture/login/alice')).json();
    const state = await client.storageState();
    expect(state.cookies.length).toBeGreaterThan(0);
    const cookie = state.cookies.map(c => `${c.name}=${c.value}`).join('; ');
    expect((await client.get('/resources', {maxRedirects:0})).status()).toBe(200);
    const bob = await (await request.get('/fixture/login/bob')).json();
    await request.post('/fixture/change/bob/remove-role');
    expect((await client.get('/api/admin', {headers:{Authorization:`Bearer ${bob.token}`}})).status()).toBe(403);
    expect((await client.get('/api/admin', {headers:{Authorization:`Bearer ${alice.token}`}})).status()).toBe(200);
    await client.post('/fixture/logout');
    const replay = await request.get('/resources', {headers:{Cookie:cookie}, maxRedirects:0});
    expect(replay.status()).toBe(302);
    expect(replay.headers().location).toBe('/signin');
  } finally { await client.dispose(); }
});
test('reauthentication rotates the old browser handle', async ({page, context}) => {
  await page.goto('/fixture/login/alice');
  const saved = await context.cookies();
  expect(saved.length).toBeGreaterThan(0);
  await page.goto('/fixture/login/alice');
  expect((await page.goto('/resources')).url()).toBe(`${baseURL}/resources`);
  await context.addCookies(saved);
  await page.goto('/resources');
  await expect(page).toHaveURL(/\/signin$/);
});
test('production signout requires CSRF and revokes the saved cookie', async ({page, context}) => {
  await page.goto('/fixture/login/alice');
  const token = await (await page.request.get('/fixture/csrf')).text();
  const saved = await context.cookies();
  expect((await page.request.post('/signout', {form:{csrf_token:'wrong'}, maxRedirects:0})).status()).toBe(403);
  expect((await page.goto('/resources')).url()).toBe(`${baseURL}/resources`);
  expect((await page.request.post('/signout', {form:{csrf_token:token}, maxRedirects:0})).status()).toBe(303);
  await context.addCookies(saved);
  await page.goto('/admin/users');
  await expect(page).toHaveURL(/\/signin$/);
});
test('idle revocation fails closed during outage and completes after recovery', async ({page, context, request}) => {
  await page.goto('/fixture/login/alice');
  const saved = await context.cookies();
  expect(saved.length).toBeGreaterThan(0);
  await page.request.post('/fixture/expire');
  await request.post('/fixture/outage/on');
  try { expect((await page.goto('/resources')).status()).toBe(503); }
  finally { await request.post('/fixture/outage/off'); }
  await page.goto('/resources');
  await expect(page).toHaveURL(/\/signin\?reason=idle$/);
  await context.addCookies(saved);
  await page.goto('/resources');
  await expect(page).toHaveURL(/\/signin$/);
});
test('viewer can open the list but gets the 403 page on save', async ({page, browser}) => {
  await page.setViewportSize({width: 390, height: 844});
  await page.goto('/fixture/login/vera');
  expect((await page.goto('/browser/records')).status()).toBe(200);
  const saved = await page.locator('#saved').textContent();
  const [refused] = await Promise.all([
    page.waitForResponse(r => r.request().method() === 'POST'),
    page.getByRole('button', {name: 'Save'}).click(),
  ]);
  expect(refused.status()).toBe(403);
  await expect(page).toHaveTitle('Access denied');
  await expect(page.getByRole('heading', {name: 'Access denied'})).toBeVisible();
  await expect(page.getByText('You do not have access to this operation.')).toBeVisible();
  // The app's own layout and stylesheet, and nothing wider than the phone screen.
  await expect(page.locator('.focused-panel')).toHaveCSS('border-top-width', '2px');
  expect(await page.evaluate(() => document.documentElement.scrollWidth)).toBeLessThanOrEqual(390);
  await page.goBack();
  await expect(page.getByRole('heading', {name: 'Records'})).toBeVisible();
  expect((await page.goto('/browser/records')).status()).toBe(200);
  await expect(page.locator('#saved')).toHaveText(saved);
  await page.getByRole('button', {name: 'Save'}).click();
  await page.getByRole('link', {name: 'Return home'}).click();
  await expect(page).toHaveURL(`${baseURL}/`);
  const editor = await browser.newContext({baseURL});
  try {
    const alice = await editor.newPage();
    await alice.goto('/fixture/login/alice');
    expect((await alice.request.post('/browser/records')).status()).toBe(201);
  } finally { await editor.close(); }
});
test('API viewer gets JSON 403 on POST', async ({request}) => {
  const vera = await (await request.get('/fixture/login/vera')).json();
  const headers = {Authorization: `Bearer ${vera.token}`};
  expect((await request.get('/api/records', {headers})).status()).toBe(200);
  const refused = await request.post('/api/records', {headers: {...headers, Accept: 'text/html'}});
  expect(refused.status()).toBe(403);
  expect(refused.headers()['content-type']).toBe('application/json');
  expect(await refused.json()).toEqual({error: 'Forbidden', message: 'You do not have access to this operation.'});
  const alice = await (await request.get('/fixture/login/alice')).json();
  expect((await request.post('/api/records', {headers: {Authorization: `Bearer ${alice.token}`}})).status()).toBe(201);
});
// Opens a user's page the way an administrator does: from the list.
async function openUser(page, name) {
  await page.setViewportSize({width: 390, height: 844});
  await page.goto('/fixture/login/alice');
  await page.goto('/admin/users');
  await page.getByRole('link', {name, exact: true}).click();
  await expect(page.getByRole('heading', {name, level: 1})).toBeVisible();
}
async function saveRoles(page, roles) {
  await page.getByLabel('Roles').fill(roles);
  const [answer] = await Promise.all([
    page.waitForResponse(r => r.request().method() === 'POST'),
    page.getByRole('button', {name: 'Update roles'}).click(),
  ]);
  return answer.status();
}
test('admin changes a role and sees it in the history', async ({page}) => {
  await openUser(page, 'rosa');
  expect(await saveRoles(page, 'user, viewer')).toBe(303);
  await expect(page.getByRole('status')).toHaveText('Roles updated.');
  await expect(page.getByRole('status')).toBeInViewport();
  const newest = page.locator('.data-table tbody tr').first();
  await expect(newest.getByRole('link', {name: 'alice'})).toBeVisible();
  await expect(newest.locator('[data-label="Before"] .badge')).toHaveText(['user']);
  await expect(newest.locator('[data-label="After"] .badge')).toHaveText(['user', 'viewer']);
  await expect(newest.locator('time')).toHaveText(/^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d$/);
  await expect(page.locator('.data-table tbody tr').last()).toContainText('System');
  // Readable on a phone: no sideways scrolling, of the page or of the table.
  for (const selector of ['html', '.data-wrap']) {
    expect(await page.locator(selector).evaluate(e => e.scrollWidth - e.clientWidth)).toBe(0);
  }
  await expect(page.locator('.data-wrap')).toBeVisible();
});
test('unknown role shows an error beside the field and changes nothing', async ({page}) => {
  await openUser(page, 'vera');
  const rows = await page.locator('.data-table tbody tr').count();
  expect(await saveRoles(page, 'viewer, boss')).toBe(422);
  await expect(page.locator('#roles-error')).toHaveText('roles do not exist: boss');
  await expect(page.locator('#roles-error')).toBeInViewport();
  await expect(page.locator('label[for="roles"]')).toBeInViewport();
  await expect(page.getByLabel('Roles')).toHaveValue('viewer, boss');
  await expect(page.getByLabel('Roles')).toHaveAttribute('aria-describedby', 'roles-error');
  await expect(page.locator('.data-table tbody tr')).toHaveCount(rows);
});
test('admin is refused a change to their own roles', async ({page}) => {
  await openUser(page, 'alice');
  const rows = await page.locator('.data-table tbody tr').count();
  expect(await saveRoles(page, 'admin, viewer')).toBe(403);
  await expect(page.locator('#roles-error')).toHaveText('you cannot change your own roles; ask another administrator');
  await expect(page.locator('#roles-error')).toBeInViewport();
  await expect(page.getByLabel('Roles')).toHaveValue('admin, viewer');
  await expect(page.locator('.data-table tbody tr')).toHaveCount(rows);
  // Still signed in, with the same role.
  expect((await page.goto('/browser/admin')).status()).toBe(200);
});
async function openSocket(page) {
  await page.evaluate(() => {
    window.messages = [];
    window.socket = new WebSocket(`ws://${location.host}/ws`);
    socket.onmessage = e => messages.push(e.data);
    window.opened = new Promise(resolve => { socket.onopen = () => resolve(true); socket.onerror = () => resolve(false); });
  });
  return page.evaluate(() => window.opened);
}
async function subscribe(page, room) {
  await page.evaluate(room => { socket.send(JSON.stringify({type:'subscribe',room})); socket.send(JSON.stringify({type:'ping'})); },room);
  await expect.poll(() => page.evaluate(() => messages.includes('{"type":"pong"}'))).toBe(true);
}
async function rawResponseStatus(headerLines) {
  const target = new URL(baseURL);
  return new Promise((resolve, reject) => {
    const socket = net.createConnection({host: target.hostname, port: Number(target.port)}, () => {
      socket.write([
        'GET /ws HTTP/1.1',
        `Host: ${target.host}`,
        ...headerLines,
        'Connection: close',
        '',
        '',
      ].join('\r\n'));
    });
    let response = '';
    socket.setTimeout(3000, () => socket.destroy(new Error('raw HTTP request timed out')));
    socket.on('data', chunk => {
      response += chunk.toString('latin1');
      const status = response.match(/^HTTP\/1\.1 (\d{3})/);
      if (status) {
        socket.destroy();
        resolve(Number(status[1]));
      }
    });
    socket.on('error', reject);
  });
}
test('WebSocket handshake denies missing, null, malformed, and unapproved origins and unauthenticated identity', async ({request}) => {
  const allowedOrigin = 'http://127.0.0.1:18764';
  expect((await request.get('/ws')).status()).toBe(403);
  expect((await request.get('/ws', {headers:{Origin:'null'}})).status()).toBe(403);
  expect((await request.get('/ws', {headers:{Origin:'not an origin'}})).status()).toBe(403);
  expect((await request.get('/ws', {headers:{Origin:'http://127.0.0.1:18764/a/..'}})).status()).toBe(403);
  expect(await rawResponseStatus([
    'Origin: http://127.0.0.1:18764',
    'Origin: http://127.0.0.1:18764',
  ])).toBe(403);
  expect((await request.get('/ws', {headers:{Origin:'http://localhost:18764'}})).status()).toBe(403);
  expect((await request.get('/ws', {headers:{Origin:allowedOrigin}})).status()).toBe(401);
  await request.get('/fixture/cache-only');
  expect((await request.get('/ws', {headers:{Origin:allowedOrigin}})).status()).toBe(401);
});
test('verified user may join only their own room and user broadcasts stay isolated', async ({browser, request}) => {
  const alice = await browser.newContext(), bob = await browser.newContext();
  try {
    const a = await alice.newPage(), b = await bob.newPage();
    const user = await (await a.goto(`${baseURL}/fixture/login/alice`)).json();
    await b.goto(`${baseURL}/fixture/login/bob`);
    expect(await openSocket(a)).toBe(true); expect(await openSocket(b)).toBe(true);
    await subscribe(a, `user:${user.id}`);
    await subscribe(b, `user:${user.id}`);
    await subscribe(b, 'unknown');
    await request.post(`/fixture/user/${user.id}`);
    await expect.poll(() => a.evaluate(() => messages)).toContain('private-user-message');
    const pongCount = await b.evaluate(() => messages.filter(m => m === '{"type":"pong"}').length);
    await b.evaluate(() => socket.send(JSON.stringify({type:'ping'})));
    await expect.poll(() => b.evaluate(() => messages.filter(m => m === '{"type":"pong"}').length)).toBe(pongCount + 1);
    expect(await b.evaluate(() => messages)).not.toContain('private-user-message');
    await request.post(`/fixture/room/${encodeURIComponent(`user:${user.id}`)}`);
    await expect.poll(() => a.evaluate(() => messages)).toContain('private-room-message');
    const roomPongs = await b.evaluate(() => messages.filter(m => m === '{"type":"pong"}').length);
    await b.evaluate(() => socket.send(JSON.stringify({type:'ping'})));
    await expect.poll(() => b.evaluate(() => messages.filter(m => m === '{"type":"pong"}').length)).toBe(roomPongs + 1);
    expect(await b.evaluate(() => messages)).not.toContain('private-room-message');
  } finally { await alice.close(); await bob.close(); }
});
