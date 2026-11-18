/* Build: x86_64-w64-mingw32-gcc -Wall -Wextra -O2 check-socket.c -o check-socket.exe -lws2_32 */
#define WIN32_LEAN_AND_MEAN
#include <winsock2.h>
#include <windows.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <wchar.h>

static const char payload[] = "Wine duplicated socket inheritance\n";
static const DWORD timeout_ms = 5000;

static int fail(const char *stage)
{
    fprintf(stderr, "%s (error %lu)\n", stage, (unsigned long)GetLastError());
    return 1;
}

static int ready(SOCKET s, int writing)
{
    fd_set fds;
    struct timeval timeout = {5, 0};
    FD_ZERO(&fds);
    FD_SET(s, &fds);
    return select(0, writing ? NULL : &fds, writing ? &fds : NULL, NULL, &timeout) == 1;
}

static int child(SOCKET s, int inherit)
{
    size_t sent = 0;
    int n;

    if (!inherit)
    {
        n = send(s, payload, sizeof(payload) - 1, 0);
        if (n != SOCKET_ERROR || WSAGetLastError() != WSAENOTSOCK)
            return fail("non-inheritable socket reached child");
        return 0;
    }
    if (setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, (const char *)&timeout_ms, sizeof(timeout_ms)))
        return fail("child send timeout");
    while (sent < sizeof(payload) - 1)
    {
        n = send(s, payload + sent, (int)(sizeof(payload) - 1 - sent), 0);
        if (n <= 0) return fail("child send");
        sent += n;
    }
    closesocket(s);
    return 0;
}

static int check(int inherit)
{
    SOCKET listener = INVALID_SOCKET, source = INVALID_SOCKET;
    SOCKET peer = INVALID_SOCKET, duplicate = INVALID_SOCKET;
    WSAPROTOCOL_INFOW info;
    struct sockaddr_in address;
    int address_size = sizeof(address), error, error_size = sizeof(error);
    u_long nonblocking = 1;
    STARTUPINFOW startup;
    PROCESS_INFORMATION process;
    wchar_t executable[MAX_PATH], command[MAX_PATH + 100];
    DWORD exit_code, flags, wait_result;
    char received[sizeof(payload) - 1];
    size_t used = 0;
    int n, result = 1, running = 0;

    memset(&startup, 0, sizeof(startup));
    startup.cb = sizeof(startup);
    memset(&process, 0, sizeof(process));
    memset(&address, 0, sizeof(address));
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    listener = WSASocketW(AF_INET, SOCK_STREAM, IPPROTO_TCP, NULL, 0, WSA_FLAG_NO_HANDLE_INHERIT);
    if (listener == INVALID_SOCKET) { fail("listener socket"); goto done; }
    if (bind(listener, (const struct sockaddr *)&address, sizeof(address)) ||
        getsockname(listener, (struct sockaddr *)&address, &address_size) || listen(listener, 1))
    { fail("loopback listener"); goto done; }
    source = WSASocketW(AF_INET, SOCK_STREAM, IPPROTO_TCP, NULL, 0, WSA_FLAG_NO_HANDLE_INHERIT);
    if (source == INVALID_SOCKET || ioctlsocket(source, FIONBIO, &nonblocking))
    { fail("source socket"); goto done; }
    if (connect(source, (const struct sockaddr *)&address, sizeof(address)) == SOCKET_ERROR &&
        WSAGetLastError() != WSAEWOULDBLOCK)
    { fail("loopback connect"); goto done; }
    if (!ready(source, 1) || getsockopt(source, SOL_SOCKET, SO_ERROR, (char *)&error, &error_size) || error)
    { fail("loopback connect completion"); goto done; }
    nonblocking = 0;
    if (ioctlsocket(source, FIONBIO, &nonblocking) || !ready(listener, 0))
    { fail("loopback accept readiness"); goto done; }
    peer = accept(listener, NULL, NULL);
    if (peer == INVALID_SOCKET || !SetHandleInformation((HANDLE)(UINT_PTR)peer, HANDLE_FLAG_INHERIT, 0))
    { fail("loopback accept"); goto done; }
    closesocket(listener);
    listener = INVALID_SOCKET;
    if (setsockopt(peer, SOL_SOCKET, SO_RCVTIMEO, (const char *)&timeout_ms, sizeof(timeout_ms)))
    { fail("parent receive timeout"); goto done; }

    if (WSADuplicateSocketW(source, GetCurrentProcessId(), &info))
    { fail("WSADuplicateSocketW"); goto done; }
    duplicate = WSASocketW(FROM_PROTOCOL_INFO, FROM_PROTOCOL_INFO, FROM_PROTOCOL_INFO, &info, 0,
                          WSA_FLAG_OVERLAPPED | (inherit ? 0 : WSA_FLAG_NO_HANDLE_INHERIT));
    if (duplicate == INVALID_SOCKET) { fail("WSASocketW duplicate"); goto done; }
    closesocket(source);
    source = INVALID_SOCKET;

    n = GetModuleFileNameW(NULL, executable, MAX_PATH);
    if (!n || n >= MAX_PATH) { fail("executable path"); goto done; }
    if (swprintf(command, sizeof(command) / sizeof(command[0]), L"\"%ls\" --child %llu %d",
                 executable, (unsigned long long)duplicate, inherit) < 0)
    { fail("child command"); goto done; }
    if (!CreateProcessW(executable, command, NULL, NULL, TRUE, 0, NULL, NULL, &startup, &process))
    { fail("CreateProcessW"); goto done; }
    running = 1;
    if (inherit)
    {
        while (used < sizeof(received))
        {
            if (!ready(peer, 0))
            { fail("parent inherited socket read readiness"); goto done; }
            n = recv(peer, received + used, (int)(sizeof(received) - used), 0);
            if (n <= 0) { fail("parent receive inherited socket payload"); goto done; }
            used += n;
        }
        if (memcmp(received, payload, sizeof(received)))
        { fail("inherited socket payload mismatch"); goto done; }
    }
    wait_result = WaitForSingleObject(process.hProcess, timeout_ms + 1000);
    if (wait_result != WAIT_OBJECT_0)
    { fail("child completion timeout"); goto done; }
    running = 0;
    if (!GetExitCodeProcess(process.hProcess, &exit_code) || exit_code)
    { fail("child exit status"); goto done; }
    if (!GetHandleInformation((HANDLE)(UINT_PTR)duplicate, &flags) ||
        !!(flags & HANDLE_FLAG_INHERIT) != inherit)
    { fail("duplicate inheritance flags"); goto done; }
    if (!inherit)
    {
        fd_set reads;
        struct timeval immediate = {0, 0};
        FD_ZERO(&reads);
        FD_SET(peer, &reads);
        if (select(0, &reads, NULL, NULL, &immediate) != 0)
        { fail("non-inheritable socket sent data"); goto done; }
    }
    printf("%s duplicated socket: PASS\n", inherit ? "inheritable" : "non-inheritable");
    result = 0;
done:
    if (running)
    {
        TerminateProcess(process.hProcess, 1);
        WaitForSingleObject(process.hProcess, timeout_ms);
    }
    if (process.hThread) CloseHandle(process.hThread);
    if (process.hProcess) CloseHandle(process.hProcess);
    if (duplicate != INVALID_SOCKET) closesocket(duplicate);
    if (peer != INVALID_SOCKET) closesocket(peer);
    if (source != INVALID_SOCKET) closesocket(source);
    if (listener != INVALID_SOCKET) closesocket(listener);
    return result;
}

int main(int argc, char **argv)
{
    WSADATA data;
    int result;
    if (WSAStartup(MAKEWORD(2, 2), &data)) return fail("WSAStartup");
    if (argc == 4 && !strcmp(argv[1], "--child"))
        result = child((SOCKET)(UINT_PTR)strtoull(argv[2], NULL, 10), atoi(argv[3]));
    else
    {
        /* Run both cases even if the first fails. */
        result = check(1);
        result |= check(0);
    }
    WSACleanup();
    return result;
}
