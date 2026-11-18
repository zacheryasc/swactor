/* Headless Wine CUI children need console metadata, not console stdio.
 * Run in Docker without -i/-t. The detached-process control must stay detached.
 */
#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#include <stdio.h>
#include <string.h>
#include <wchar.h>

#ifndef PROC_THREAD_ATTRIBUTE_JOB_LIST
#define PROC_THREAD_ATTRIBUTE_JOB_LIST ((DWORD_PTR)0x0002000d)
#endif

static int fail(const char *stage)
{
    fprintf(stderr, "%s (error %lu)\n", stage, (unsigned long)GetLastError());
    return 1;
}

static int child(int detached)
{
    const DWORD streams[] = {STD_INPUT_HANDLE, STD_OUTPUT_HANDLE, STD_ERROR_HANDLE};
    CONSOLE_SCREEN_BUFFER_INFO info;
    HANDLE console;
    DWORD mode, count;
    BOOL in_job;
    char input;
    unsigned int i;

    if (!IsProcessInJob(GetCurrentProcess(), NULL, &in_job) || !in_job)
        return fail("child was not admitted to its job");
    for (i = 0; i < sizeof(streams) / sizeof(streams[0]); ++i)
    {
        HANDLE stream = GetStdHandle(streams[i]);
        if (GetFileType(stream) != FILE_TYPE_PIPE || GetConsoleMode(stream, &mode))
            return fail("a redirected standard handle became a console");
    }
    console = CreateFileW(L"CONOUT$", GENERIC_READ | GENERIC_WRITE,
                          FILE_SHARE_READ | FILE_SHARE_WRITE, NULL, OPEN_EXISTING, 0, NULL);
    if (detached)
    {
        if (console != INVALID_HANDLE_VALUE)
        {
            CloseHandle(console);
            return fail("DETACHED_PROCESS unexpectedly acquired a console");
        }
    }
    else
    {
        if (console == INVALID_HANDLE_VALUE) return fail("headless child cannot open CONOUT$");
        if (!GetConsoleScreenBufferInfo(console, &info) || info.dwSize.X <= 0 || info.dwSize.Y <= 0)
        {
            CloseHandle(console);
            return fail("headless console has no usable screen buffer");
        }
        CloseHandle(console);
    }
    if (!ReadFile(GetStdHandle(STD_INPUT_HANDLE), &input, 1, &count, NULL) || count != 1 || input != 'I')
        return fail("redirected input changed");
    if (!WriteFile(GetStdHandle(STD_OUTPUT_HANDLE), "OUT", 3, &count, NULL) || count != 3)
        return fail("redirected stdout failed");
    if (!WriteFile(GetStdHandle(STD_ERROR_HANDLE), "ERR", 3, &count, NULL) || count != 3)
        return fail("redirected stderr failed");
    return 23;
}

static int check(DWORD flags, int detached)
{
    SECURITY_ATTRIBUTES security = {sizeof(security), NULL, TRUE};
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION limits = {0};
    STARTUPINFOEXW startup = {0};
    PROCESS_INFORMATION process = {0};
    HANDLE pipes[3][2] = {{NULL, NULL}, {NULL, NULL}, {NULL, NULL}};
    HANDLE job = NULL;
    SIZE_T size = 0;
    wchar_t executable[MAX_PATH], command[MAX_PATH + 32];
    DWORD count, exit_code;
    char output[3];
    unsigned int i;
    int result = 1, attributes_ready = 0;

    for (i = 0; i < 3; ++i)
    {
        if (!CreatePipe(&pipes[i][0], &pipes[i][1], &security, 0) ||
            !SetHandleInformation(pipes[i][i == 0 ? 1 : 0], HANDLE_FLAG_INHERIT, 0))
        { fail("create redirected pipes"); goto done; }
    }
    job = CreateJobObjectW(NULL, NULL);
    limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
    if (!job || !SetInformationJobObject(job, JobObjectExtendedLimitInformation, &limits, sizeof(limits)))
    { fail("create owned job"); goto done; }
    InitializeProcThreadAttributeList(NULL, 1, 0, &size);
    startup.lpAttributeList = HeapAlloc(GetProcessHeap(), 0, size);
    if (!startup.lpAttributeList || !InitializeProcThreadAttributeList(startup.lpAttributeList, 1, 0, &size))
    { fail("initialize startup attributes"); goto done; }
    attributes_ready = 1;
    if (!UpdateProcThreadAttribute(startup.lpAttributeList, 0, PROC_THREAD_ATTRIBUTE_JOB_LIST,
                                   &job, sizeof(job), NULL, NULL))
    { fail("set atomic job admission"); goto done; }
    startup.StartupInfo.cb = sizeof(startup);
    startup.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
    startup.StartupInfo.hStdInput = pipes[0][0];
    startup.StartupInfo.hStdOutput = pipes[1][1];
    startup.StartupInfo.hStdError = pipes[2][1];
    if (!GetModuleFileNameW(NULL, executable, MAX_PATH))
    { fail("find probe executable"); goto done; }
    swprintf(command, sizeof(command) / sizeof(command[0]), L"\"%ls\" %ls", executable,
             detached ? L"--detached-child" : L"--child");
    if (!CreateProcessW(executable, command, NULL, NULL, TRUE,
                        flags | EXTENDED_STARTUPINFO_PRESENT, NULL, NULL, &startup.StartupInfo, &process))
    { fail("create probe child"); goto done; }
    for (i = 0; i < 3; ++i)
    {
        unsigned int end = i == 0 ? 0 : 1;
        CloseHandle(pipes[i][end]);
        pipes[i][end] = NULL;
    }
    if (!WriteFile(pipes[0][1], "I", 1, &count, NULL) || count != 1)
    { fail("write child input"); goto done; }
    /* Keep stdin open: child completion must not require EOF. */
    if (WaitForSingleObject(process.hProcess, 10000) != WAIT_OBJECT_0 ||
        !GetExitCodeProcess(process.hProcess, &exit_code) || exit_code != 23)
    { fail("child failed or did not exit with stdin open"); goto done; }
    CloseHandle(job);
    job = NULL;
    for (i = 1; i < 3; ++i)
    {
        if (!ReadFile(pipes[i][0], output, sizeof(output), &count, NULL) || count != sizeof(output) ||
            memcmp(output, i == 1 ? "OUT" : "ERR", sizeof(output)))
        { fail("redirected output bytes changed"); goto done; }
    }
    result = 0;

done:
    if (job) CloseHandle(job);
    if (process.hProcess)
    {
        if (WaitForSingleObject(process.hProcess, 10000) != WAIT_OBJECT_0) result = fail("job did not reap child");
        CloseHandle(process.hProcess);
        CloseHandle(process.hThread);
    }
    if (attributes_ready) DeleteProcThreadAttributeList(startup.lpAttributeList);
    if (startup.lpAttributeList) HeapFree(GetProcessHeap(), 0, startup.lpAttributeList);
    for (i = 0; i < 3; ++i)
    {
        if (pipes[i][0]) CloseHandle(pipes[i][0]);
        if (pipes[i][1]) CloseHandle(pipes[i][1]);
    }
    return result;
}

int main(int argc, char **argv)
{
    if (argc == 2 && !strcmp(argv[1], "--child")) return child(0);
    if (argc == 2 && !strcmp(argv[1], "--detached-child")) return child(1);
    if (GetConsoleCP()) return fail("run this probe without a terminal/console");
    if (check(CREATE_NEW_PROCESS_GROUP, 0) || check(CREATE_NO_WINDOW, 0) || check(DETACHED_PROCESS, 1)) return 1;
    puts("PASS: headless console metadata, unchanged pipe streams, atomic job admission, detached control");
    return 0;
}
