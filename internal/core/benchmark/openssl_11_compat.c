// The milvus-storage rust bridge calls OpenSSL 1.1 names
// (EVP_CIPHER_CTX_key_length, FIPS_mode, SSL_get_peer_certificate, ...).
// Those names are macros in OpenSSL 3, so libmilvus-storage.so keeps
// load-time GLOB_DAT relocations. This executable defines the old names
// and forwards them to the OpenSSL 3 functions. --export-dynamic makes
// the dynamic loader bind the shared library to these definitions.

#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/ssl.h>

#undef EVP_MD_type
#undef EVP_MD_size
#undef EVP_MD_block_size
#undef EVP_CIPHER_nid
#undef EVP_CIPHER_block_size
#undef EVP_CIPHER_key_length
#undef EVP_CIPHER_iv_length
#undef EVP_CIPHER_flags
#undef EVP_CIPHER_CTX_block_size
#undef EVP_CIPHER_CTX_key_length
#undef EVP_CIPHER_CTX_iv_length
#undef EVP_CIPHER_CTX_num
#undef EVP_PKEY_id
#undef ERR_put_error
#undef SSL_get_peer_certificate

int
EVP_MD_type(const EVP_MD* md) {
    return EVP_MD_get_type(md);
}

int
EVP_MD_size(const EVP_MD* md) {
    return EVP_MD_get_size(md);
}

int
EVP_MD_block_size(const EVP_MD* md) {
    return EVP_MD_get_block_size(md);
}

int
EVP_CIPHER_nid(const EVP_CIPHER* cipher) {
    return EVP_CIPHER_get_nid(cipher);
}

int
EVP_CIPHER_block_size(const EVP_CIPHER* cipher) {
    return EVP_CIPHER_get_block_size(cipher);
}

int
EVP_CIPHER_key_length(const EVP_CIPHER* cipher) {
    return EVP_CIPHER_get_key_length(cipher);
}

int
EVP_CIPHER_iv_length(const EVP_CIPHER* cipher) {
    return EVP_CIPHER_get_iv_length(cipher);
}

unsigned long
EVP_CIPHER_flags(const EVP_CIPHER* cipher) {
    return EVP_CIPHER_get_flags(cipher);
}

int
EVP_CIPHER_CTX_block_size(const EVP_CIPHER_CTX* ctx) {
    return EVP_CIPHER_CTX_get_block_size(ctx);
}

int
EVP_CIPHER_CTX_key_length(const EVP_CIPHER_CTX* ctx) {
    return EVP_CIPHER_CTX_get_key_length(ctx);
}

int
EVP_CIPHER_CTX_iv_length(const EVP_CIPHER_CTX* ctx) {
    return EVP_CIPHER_CTX_get_iv_length(ctx);
}

int
EVP_CIPHER_CTX_num(const EVP_CIPHER_CTX* ctx) {
    return EVP_CIPHER_CTX_get_num(ctx);
}

int
EVP_PKEY_id(const EVP_PKEY* pkey) {
    return EVP_PKEY_get_id(pkey);
}

void
ERR_put_error(int lib, int func, int reason, const char* file, int line) {
    (void)func;
    ERR_new();
    ERR_set_debug(file, line, NULL);
    ERR_set_error(lib, reason, NULL);
}

int
FIPS_mode(void) {
    return 0;
}

int
FIPS_mode_set(int onoff) {
    return onoff == 0;
}

X509*
SSL_get_peer_certificate(const SSL* ssl) {
    return SSL_get1_peer_certificate(ssl);
}
