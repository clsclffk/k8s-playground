// 생성 API 응답에서 받은 실습 환경 이름
let namespace;

let retryTimer;
const labController = new AbortController();

const statusElement = document.getElementById("status");
const colors = {
    gray: "#a3a3a3",
    green: "#86efac",
    yellow: "#facc15",
    red: "#f87171"
};

const messages = {
    preparing: ["Preparing your environment...", colors.gray],
    ready: ["Your environment is ready.", colors.green],
    duplicate: [
        "You already have an active session in another tab. Please end it before starting a new one.",
        colors.yellow
    ],
    unavailable: ["No environments are available right now. Retrying in 5 seconds...", colors.yellow],
    invalid: ["Unable to verify your session. Please refresh the page.", colors.red],
    error: ["Something went wrong. Please try again later.", colors.red],
    // 현재 서버는 만료 여부를 전송하지 않으므로 연결 종료만으로 만료를 판단하지 않는다.
    expired: ["Your session has expired. Please start a new session.", colors.yellow],
    ended: ["Your session has ended.", colors.gray],
    disconnected: ["Connection lost. Please refresh the page.", colors.red]
};

let currentStatus;
function showStatus(state) {
    if (currentStatus === "ended" || currentStatus === "expired") return;

    currentStatus = state;
    const [message, color] = messages[state];
    statusElement.textContent = message;
    statusElement.style.color = color;
}

function reportDisconnect() {
    if (!labController.signal.aborted) showStatus("disconnected");
}

const terminals = {};
const sockets = {};

const nodes = ["master", "worker"];

// 노드별 터미널 생성
nodes.forEach((node) => {
    terminals[node] = new Terminal({
        cursorBlink: true,
        fontSize: 14,
        cols: 120,
        rows: 30,
        theme: {
            background: "#000000",
            foreground: "#e5e5e5"
        }
    });

    terminals[node].open(
        document.getElementById(`${node}-terminal`)
    );

    // 사용자 입력을 WebSocket으로 전달
    terminals[node].onData((data) => {
        const socket = sockets[node];

        if (socket && socket.readyState === WebSocket.OPEN) {
            socket.send(data);
        }
    });
});


// WebSocket 연결
function connectTerminal(node) {
    const protocol =
        location.protocol === "https:" ? "wss:" : "ws:";

    const socket = new WebSocket(
        `${protocol}//${location.host}/ws/${namespace}/${node}`
    );

    sockets[node] = socket;
    socket.binaryType = "arraybuffer";

    socket.onmessage = (event) => {
        if (event.data instanceof ArrayBuffer) {
            terminals[node].write(
                new Uint8Array(event.data)
            );
        } else {
            terminals[node].write(event.data);
        }
    };

    socket.onclose = () => {
        reportDisconnect();
        terminals[node].writeln("\r\n[Disconnected]");
    };

    socket.onerror = () => {
        reportDisconnect();
        terminals[node].writeln("\r\n[Connection error]");
    };
}


// 실습 환경 생성 또는 할당 요청
async function createLab() {
    const { signal } = labController;

    try {
        const response = await fetch("/labs", {
            method: "POST",
            signal
        });

        if (signal.aborted) return;

        // 할당 가능한 환경이 없으면 응답을 모두 받은 후 5초 뒤 재요청
        if (response.status === 503) {
            await response.text();
            if (signal.aborted) return;

            showStatus("unavailable");
            retryTimer = setTimeout(createLab, 5000);
            return;
        }

        if (response.status !== 201) {
            const errors = { 400: "invalid", 409: "duplicate" };
            showStatus(errors[response.status] ?? "error");
            return;
        }

        const result = await response.json();
        if (signal.aborted) return;

        if (result.status !== "ready" || !result.namespace) {
            showStatus("error");
            return;
        }

        namespace = result.namespace;

        showStatus("ready");

        // Master와 Worker 터미널 자동 연결
        connectTerminal("master");
        connectTerminal("worker");

        terminals.master.focus();

    } catch {
        if (!signal.aborted) showStatus("error");
    }
}


// Control Plane / Worker 탭 전환
document.querySelectorAll(".tab").forEach((tab) => {
    tab.addEventListener("click", () => {
        const node = tab.dataset.node;

        document.querySelectorAll(".tab").forEach((item) => {
            item.classList.remove("active");
        });

        tab.classList.add("active");

        nodes.forEach((name) => {
            document
                .getElementById(`${name}-terminal`)
                .classList.toggle("hidden", name !== node);
        });

        terminals[node].refresh(0, terminals[node].rows - 1);
        terminals[node].focus();
    });
});


// 페이지 종료 시 실습 환경 삭제 요청 (best effort)
window.addEventListener("pagehide", () => {
    clearTimeout(retryTimer);
    labController.abort();

    if (namespace) {
        fetch(`/labs/${namespace}`, {
            method: "DELETE",
            keepalive: true
        }).then(response => {
            if (response.status === 202) showStatus("ended");
        }).catch(() => {});
    }

    Object.values(sockets).forEach((socket) => {
        socket.close();
    });
});


// 페이지 접속 시 자동 실행
showStatus("preparing");
createLab();
