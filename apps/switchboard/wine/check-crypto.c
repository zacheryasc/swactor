/* Build: x86_64-w64-mingw32-gcc -Wall -Wextra -O2 check-crypto.c -o check-crypto.exe -lcrypt32
 * Run without arguments to check the contract, or --dump to compare implementations.
 */
#include <windows.h>
#include <wincrypt.h>
#include <stdio.h>
#include <string.h>

#ifndef CRYPT_STRING_STRICT
#define CRYPT_STRING_STRICT 0x20000000
#endif

struct test_case
{
    const char *name, *text;
    DWORD flags, chars;
    const char *bytes;
    DWORD size, format, skip, error;
};

#define STRICT_FLAG CRYPT_STRING_STRICT
#define B64 CRYPT_STRING_BASE64
#define GOOD(name, text, flags, bytes, size, format, skip) \
    {name, text, flags, 0, bytes, size, format, skip, 0}
#define BAD(name, text, flags, error) \
    {name, text, flags, 0, NULL, 0, 0, 0, error}

static const struct test_case cases[] =
{
    GOOD("inherited-fds", "AAAAAAEBAQA=", B64 | STRICT_FLAG, "\0\0\0\0\1\1\1\0", 8, B64, 0),
    GOOD("whitespace", " \tAA AA\r\nAAEBAQA= \r\n\t", B64 | STRICT_FLAG, "\0\0\0\0\1\1\1\0", 8, B64, 0),
    GOOD("three-padding", "V===", B64 | STRICT_FLAG, "T", 1, B64, 0),
    GOOD("full-block-padding", "VVVV===", B64 | STRICT_FLAG, "UUU", 3, B64, 0),
    GOOD("no-padding", "VVVV", B64 | STRICT_FLAG, "UUU", 3, B64, 0),
    GOOD("base64-any", "AAAAAAEBAQA=", CRYPT_STRING_BASE64_ANY | STRICT_FLAG,
         "\0\0\0\0\1\1\1\0", 8, B64, 0),
    GOOD("header", "x\n-----BEGIN foo-----\r\nV===\r\n-----END bar-----\r\nignored", STRICT_FLAG,
         "T", 1, CRYPT_STRING_BASE64HEADER, 2),
    GOOD("request-header", "-----BEGIN foo-----\nVV==\n-----END bar-----", CRYPT_STRING_BASE64REQUESTHEADER | STRICT_FLAG,
         "U", 1, CRYPT_STRING_BASE64REQUESTHEADER, 0),
    GOOD("crl-header", "-----BEGIN foo-----\nVVV=\n-----END bar-----", CRYPT_STRING_BASE64X509CRLHEADER | STRICT_FLAG,
         "UU", 2, CRYPT_STRING_BASE64X509CRLHEADER, 0),
    GOOD("header-any", "-----BEGIN foo-----\nVV==\n-----END bar-----", CRYPT_STRING_BASE64_ANY | STRICT_FLAG,
         "U", 1, CRYPT_STRING_BASE64HEADER, 0),
    BAD("trailing-letter", "VV==A", B64 | STRICT_FLAG, ERROR_INVALID_DATA),
    BAD("trailing-symbol", "VV==!", B64 | STRICT_FLAG, ERROR_INVALID_DATA),
    BAD("excess-padding", "VVVV====", B64 | STRICT_FLAG, ERROR_INVALID_DATA),
    GOOD("partial-block-padding", "V====", B64 | STRICT_FLAG, "T", 1, B64, 0),
    GOOD("one-symbol-tail-boundary", "V======", B64 | STRICT_FLAG, "T", 1, B64, 0),
    GOOD("two-symbol-tail-boundary", "VV=====", B64 | STRICT_FLAG, "U", 1, B64, 0),
    GOOD("three-symbol-tail-boundary", "VVV====", B64 | STRICT_FLAG, "UU", 2, B64, 0),
    GOOD("spaced-tail", "VV== = = =", B64 | STRICT_FLAG, "U", 1, B64, 0),
    BAD("one-symbol-excess-tail", "V=======", B64 | STRICT_FLAG, ERROR_INVALID_DATA),
    BAD("two-symbol-excess-tail", "VV======", B64 | STRICT_FLAG, ERROR_INVALID_DATA),
    BAD("three-symbol-excess-tail", "VVV=====", B64 | STRICT_FLAG, ERROR_INVALID_DATA),
    BAD("space-inside-padding", "V= ==", B64 | STRICT_FLAG, ERROR_INVALID_DATA),
    BAD("newline-inside-padding", "VV=\n=", B64 | STRICT_FLAG, ERROR_INVALID_DATA),
    BAD("vertical-tab-tail", "VV==\v", B64 | STRICT_FLAG, ERROR_INVALID_DATA),
    BAD("form-feed-tail", "VV==\f", B64 | STRICT_FLAG, ERROR_INVALID_DATA),
    GOOD("unpadded-one-symbol", "V", B64 | STRICT_FLAG, "T", 1, B64, 0),
    GOOD("unpadded-two-symbols", "VV", B64 | STRICT_FLAG, "U", 1, B64, 0),
    GOOD("unpadded-three-symbols", "VVV", B64 | STRICT_FLAG, "UU", 2, B64, 0),
    GOOD("strict-hex", "4142", CRYPT_STRING_HEX | STRICT_FLAG, "AB", 2, CRYPT_STRING_HEX, 0),
    GOOD("strict-any-base64", "VVVV", CRYPT_STRING_ANY | STRICT_FLAG, "UUU", 3, B64, 0),
    BAD("bad-header-tail", "-----BEGIN foo-----\nVV==!\n-----END bar-----", STRICT_FLAG, ERROR_INVALID_DATA),
    BAD("bad-header-any-tail", "-----BEGIN foo-----\nVV==!\n-----END bar-----",
        CRYPT_STRING_BASE64_ANY | STRICT_FLAG, ERROR_INVALID_DATA),
    BAD("bad-base64-any-tail", "VV==!", CRYPT_STRING_BASE64_ANY | STRICT_FLAG, ERROR_INVALID_DATA),
    BAD("unsupported-high-flag", "VVVV", B64 | STRICT_FLAG | 0x10000000, ERROR_INVALID_DATA),
    BAD("unsupported-type", "VVVV", STRICT_FLAG | 15, ERROR_INVALID_DATA),
    GOOD("legacy-tail", "VV==!", B64, "U", 1, B64, 0),
    GOOD("legacy-padding", "V========", B64, "T", 1, B64, 0),
    BAD("legacy-incomplete-padding", "VV=", B64, ERROR_INVALID_DATA),
    {"explicit-length", "VVVV!", B64 | STRICT_FLAG, 4, "UUU", 3, B64, 0, 0},
};

static int check(const struct test_case *test, BOOL wide, BOOL query, BOOL dump)
{
    WCHAR text[256];
    BYTE buffer[128];
    DWORD size = query ? 0 : sizeof(buffer), skip = 0xdeadbeef, format = 0xdeadbeef, error;
    BOOL ret;
    unsigned int i;
    int failed = 0;

    for (i = 0; i <= strlen(test->text); ++i) text[i] = (unsigned char)test->text[i];
    memset(buffer, 0xcc, sizeof(buffer));
    SetLastError(0xdeadbeef);
    if (wide)
        ret = CryptStringToBinaryW(text, test->chars, test->flags, query ? NULL : buffer,
                                  &size, &skip, &format);
    else
        ret = CryptStringToBinaryA(test->text, test->chars, test->flags, query ? NULL : buffer,
                                  &size, &skip, &format);
    error = GetLastError();
    if (!dump)
    {
        if (test->error)
            failed = ret || error != test->error;
        else
            failed = !ret || size != test->size || format != test->format || skip != test->skip ||
                     (!query && memcmp(buffer, test->bytes, test->size));
    }
    if (dump || failed)
    {
        printf("%s %c %s: ret=%d error=%lu size=%lu skip=%lu flags=%08lx bytes=",
               test->name, wide ? 'W' : 'A', query ? "query" : "decode",
               ret, error, size, skip, format);
        if (!query && ret)
            for (i = 0; i < size && i < sizeof(buffer); ++i) printf("%02x", buffer[i]);
        printf("%s\n", failed ? " FAIL" : "");
    }
    return failed;
}

static void dump_edges(void)
{
    static const char *const tails[] =
    {
        "", "V", "VV", "VVV", "VVVV", "V===", "VV=", "VV==", "VV===",
        "VVVV=", "VVVV===", "VVVV====", "VV== =", "VV==A", "VV==\v", "VV==\f",
        "VV==\r\n", "VV= =", "====", "===", "=", "VVV==", "V=== ="
    };
    static const DWORD types[] = {CRYPT_STRING_BINARY, CRYPT_STRING_HEX, CRYPT_STRING_ANY};
    struct test_case test = {0};
    char name[48];
    unsigned int i;

    test.flags = B64 | STRICT_FLAG;
    for (i = 0; i < sizeof(tails) / sizeof(tails[0]); ++i)
    {
        snprintf(name, sizeof(name), "edge-%u", i);
        test.name = name;
        test.text = tails[i];
        check(&test, FALSE, TRUE, TRUE);
        check(&test, TRUE, TRUE, TRUE);
    }
    for (i = 0; i < sizeof(types) / sizeof(types[0]); ++i)
    {
        snprintf(name, sizeof(name), "type-%lu", types[i]);
        test.name = name;
        test.text = "4142";
        test.flags = types[i] | STRICT_FLAG;
        check(&test, FALSE, TRUE, TRUE);
        check(&test, TRUE, TRUE, TRUE);
    }
}

int main(int argc, char **argv)
{
    BOOL dump = argc == 2 && !strcmp(argv[1], "--dump");
    unsigned int i;
    int failures = 0;

    if (argc > 1 && !dump)
    {
        fprintf(stderr, "usage: check-crypto.exe [--dump]\n");
        return 2;
    }
    for (i = 0; i < sizeof(cases) / sizeof(cases[0]); ++i)
    {
        failures += check(&cases[i], FALSE, TRUE, dump);
        failures += check(&cases[i], TRUE, TRUE, dump);
        failures += check(&cases[i], FALSE, FALSE, dump);
        failures += check(&cases[i], TRUE, FALSE, dump);
    }
    if (dump) dump_edges();
    else printf("crypt32 strict: %u cases, %d failures\n", (unsigned int)(sizeof(cases) / sizeof(cases[0])), failures);
    return failures ? 1 : 0;
}
