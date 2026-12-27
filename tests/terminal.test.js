const test = require("node:test");
const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { runInNewContext } = require("node:vm");

const script = readFileSync(require.resolve("../frontend/terminal.js"), "utf8");
const flush = () => new Promise(resolve => setImmediate(resolve));

// 브라우저와 서버 없이 요청, 타이머, 터미널 연결 확인
function openPage() {
    const status = { style: {} };
    const requests = [];
    const sockets = [];
    const timers = new Map();
    const events = {};

    const showStatus = runInNewContext(script + "\nshowStatus;", {
        AbortController,
        location: { protocol: "https:", host: "example.test" },
        document: { getElementById: () => status, querySelectorAll: () => [] },
        window: { addEventListener: (name, fn) => events[name] = fn },
        Terminal: class {
            open() {}
            onData() {}
            focus() {}
            writeln() {}
        },
        WebSocket: class {
            constructor(url) {
                this.url = url;
                sockets.push(this);
            }
            close() { this.closed = true; }
        },
        fetch: (url, options) => new Promise(resolve => {
            requests.push({ url, ...options, resolve });
        }),
        setTimeout(fn, delay) {
            assert.equal(delay, 5000);
            const id = Symbol();
            timers.set(id, fn);
            return id;
        },
        clearTimeout: id => timers.delete(id)
    });

    function retry() {
        assert.equal(timers.size, 1);
        const [[id, fn]] = timers;
        timers.delete(id);
        fn();
    }

    return { showStatus, status, requests, sockets, timers, retry, hide: events.pagehide };
}

function assertStatus(page, message, color) {
    assert.equal(page.status.textContent, message);
    assert.equal(page.status.style.color, color);
}

const ready = () => new Response(JSON.stringify({
    namespace: "lab-test", status: "ready"
}), { status: 201 });

test("503 응답 완료 후 한 번씩 재시도하고 할당 성공 시 중단", async () => {
    const page = openPage();
    for (let i = 0; i < 2; i++) {
        assert.equal(page.requests.length, i + 1);
        assert.equal(page.timers.size, 0);
        const request = page.requests[i];
        assert.equal(request.url, "/labs");
        assert.equal(request.method, "POST");
        let finish;
        request.resolve({ status: 503, text: () => new Promise(r => finish = r) });
        await flush();
        assert.equal(page.timers.size, 0);
        finish();
        await flush();
        assertStatus(page, "No environments are available right now. Retrying in 5 seconds...", "#facc15");
        assert.equal(page.sockets.length, 0);
        page.retry();
    }
    page.requests[2].resolve(ready());
    await flush();
    assert.equal(page.timers.size, 0);
    assert.deepEqual(page.sockets.map(s => s.url), [
        "wss://example.test/ws/lab-test/master",
        "wss://example.test/ws/lab-test/worker"
    ]);
});

test("첫 요청 성공 및 페이지 종료 시 기존 삭제와 연결 종료 유지", async () => {
    const page = openPage();
    page.requests[0].resolve(ready());
    await flush();
    assertStatus(page, "Your environment is ready.", "#86efac");
    assert.equal(page.sockets.length, 2);
    page.hide();
    assert.ok(page.sockets.every(s => s.closed));
    assert.equal(page.requests[1].url, "/labs/lab-test");
    assert.equal(page.requests[1].method, "DELETE");
    assert.equal(page.requests[1].keepalive, true);
});

test("503 이외의 오류는 재시도하지 않음", async () => {
    const page = openPage();
    page.requests[0].resolve(new Response(null, { status: 500 }));
    await flush();
    assertStatus(page, "Something went wrong. Please try again later.", "#f87171");
    assert.equal(page.timers.size, 0);
});

test("페이지 종료 시 재시도 타이머 제거", async () => {
    const page = openPage();
    page.requests[0].resolve(new Response(null, { status: 503 }));
    await flush();
    assert.equal(page.timers.size, 1);
    page.hide();
    assert.equal(page.timers.size, 0);
});

test("페이지 종료 시 요청 중단 및 늦게 도착한 응답 무시", async () => {
    for (const response of [ready(), new Response(null, { status: 503 })]) {
        const page = openPage();
        page.hide();
        assert.ok(page.requests[0].signal.aborted);
        page.requests[0].resolve(response);
        await flush();
        assert.equal(page.sockets.length, 0);
        assert.equal(page.timers.size, 0);
    }
});

test("409로 거절된 탭을 닫아도 기존 실습에 삭제 요청을 보내지 않음", async () => {
    const page = openPage();
    page.requests[0].resolve(new Response(null, { status: 409 }));
    await flush();
    assertStatus(page,
        "You already have an active session in another tab. Please end it before starting a new one.",
        "#facc15");
    assert.equal(page.timers.size, 0);
    page.hide();
    assert.equal(page.requests.length, 1);
    assert.equal(page.sockets.length, 0);
    assert.equal(page.timers.size, 0);
});

test("준비 중 표시 및 쿠키 오류", async () => {
    const page = openPage();
    assertStatus(page, "Preparing your environment...", "#a3a3a3");
    page.requests[0].resolve(new Response(null, { status: 400 }));
    await flush();
    assertStatus(page, "Unable to verify your session. Please refresh the page.", "#f87171");
    assert.equal(page.timers.size, 0);
    assert.equal(page.sockets.length, 0);
});

test("종료 사유가 없는 소켓 닫힘은 만료로 추정하지 않음", async () => {
    const page = openPage();
    page.requests[0].resolve(ready());
    await flush();
    page.sockets[0].onclose({ code: 1000 });
    assertStatus(page, "Connection lost. Please refresh the page.", "#f87171");
    assert.equal(page.requests.length, 1);
    assert.equal(page.sockets[1].closed, undefined);
});

test("페이지 종료 중 소켓 이벤트는 무시하고 DELETE 접수 후 종료 표시", async () => {
    const page = openPage();
    page.requests[0].resolve(ready());
    await flush();
    page.hide();
    page.sockets[0].onclose();
    assertStatus(page, "Your environment is ready.", "#86efac");
    page.requests[1].resolve(new Response(null, { status: 202 }));
    await flush();
    page.sockets[1].onerror();
    assertStatus(page, "Your session has ended.", "#a3a3a3");
});

test("명시적으로 설정된 만료 안내는 소켓 오류와 종료 후에도 유지", async () => {
    const page = openPage();
    page.requests[0].resolve(ready());
    await flush();
    page.showStatus("expired");
    page.sockets[0].onerror();
    page.sockets[1].onclose();
    assertStatus(page, "Your session has expired. Please start a new session.", "#facc15");
});
