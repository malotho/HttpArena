// HttpArena benchmark handler module for naati (compiled into naati via wire-module.pl).
// Uses Goose's built-in stdlib `json` module (stdlib/json.goose) for parsing /data/dataset.json
// at startup and as the RFC 8259 escape fallback for the live `checkfree` /json/{count} serializer.
// Answers /baseline11 (GET/POST), /baseline2 (GET), /json/{count}?m={multiplier} (GET),
// /echo (POST), /delay/{ms} (GET, non-blocking CS_DELAY timer), /spec (GET/HEAD/OPTIONS/POST),
// /spec/headers (GET/POST), /benchmark.BenchmarkService/GetSum (POST unary gRPC), and
// /pipeline (fallback); /static/* and /pipeline run on naati's native fast paths.
import std;
import json;
import core.sys;
import core.hash;
import http.hsys;
import http.hreq;
import http.hstate;
import http.hvar;
import http.hout;
import http.hmods;
import http.haccess;
import http.hconn;
import http.h2;
import upstream.uengine;
import conf.http_conf;

let ARENA_MAX_ITEMS = 64;
let ARENA_MAX_TAGS = 8;

struct ArenaStr { off: i64 = 0, len: i64 = 0 }

struct ArenaItem {
    id: i64 = 0,
    price: i64 = 0,
    quantity: i64 = 0,
    score: i64 = 0,
    rating_count: i64 = 0,
    active: bool = false,
    name: ArenaStr = ArenaStr {},
    category: ArenaStr = ArenaStr {},
    tag_off: i64[8] = [0; 8],
    tag_len: i64[8] = [0; 8],
    ntags: i64 = 0,
}

var arena_raw: u8[>..] = [];
var arena_str_pool: u8[>..] = [];
var arena_scratch: u8[>..] = [];
var arena_items: ArenaItem[64] = [ArenaItem {}; 64];
var arena_item_count: i64 = 0;
var arena_loaded: bool = false;
var arena_echo_buf: u8[>..<] = [];
var arena_num_buf: u8[>..<] = [];
var arena_hdr_buf: u8[>..<] = [];
var arena_json_buf: u8[>..<] = [];
var arena_jbuf: u8[>..] = [];
var arena_jesc_bs = byte_set("");
var arena_jesc_ok: bool = false;
var arena_ws_key: u8[>..<] = [];
var arena_ws_tmp: u8[>..<] = [];
var arena_ws_b64: u8[>..<] = [];
var arena_ws_out: u8[>..<] = [];

const ARENA_DPAIRS = "00010203040506070809101112131415161718192021222324252627282930313233343536373839404142434445464748495051525354555657585960616263646566676869707172737475767778798081828384858687888990919293949596979899";

checkfree inline fn arena_jb_lit(dst: u8[:]&, s: const u8[:]) -> bool {
    let n = s.len;
    if n > dst.len { return false; }
    pf_copy(dst[..n], s);
    dst = dst[n..];
    return true;
}

checkfree inline fn arena_jb_ch(dst: u8[:]&, ch: u8) {
    if dst.len == 0 { return; }
    dst[0] = ch;
    dst = dst[1..];
}

checkfree inline fn arena_jb_d2(dst: u8[:]&, v: i64) {
    let k = v * 2;
    let k2 = k + 2;
    if dst.len < 2 || k < 0 || k2 < k || k2 > ARENA_DPAIRS.len { return; }
    let dp = ARENA_DPAIRS[k..k2];
    if dp.len < 2 { return; }
    dst[0] = dp[0];
    dst[1] = dp[1];
    dst = dst[2..];
}

checkfree inline fn arena_jb_u4(dst: u8[:]&, v: i64) {
    if v < 10 {
        arena_jb_ch(dst, '0' + (v as! u8));
    } else if v < 100 {
        arena_jb_d2(dst, v);
    } else if v < 1000 {
        let hi = v / 100;
        arena_jb_ch(dst, '0' + (hi as! u8));
        arena_jb_d2(dst, v - hi * 100);
    } else {
        let hi = v / 100;
        arena_jb_d2(dst, hi);
        arena_jb_d2(dst, v - hi * 100);
    }
}

checkfree inline fn arena_jb_u4_pad(dst: u8[:]&, v: i64) {
    let hi = v / 100;
    arena_jb_d2(dst, hi);
    arena_jb_d2(dst, v - hi * 100);
}

checkfree inline fn arena_jb_i64(dst: u8[:]&, v0: i64) -> bool {
    if dst.len < 24 { return false; }
    if v0 >= 0 && v0 < 10000 {
        arena_jb_u4(dst, v0);
        return true;
    }
    if v0 >= 10000 && v0 < 100000000 {
        let hi = v0 / 10000;
        arena_jb_u4(dst, hi);
        arena_jb_u4_pad(dst, v0 - hi * 10000);
        return true;
    }
    var v = v0;
    if v < 0 {
        if v == -9223372036854775807 - 1 { return false; }
        arena_jb_ch(dst, '-');
        v = -v;
    }
    if v < 10000 {
        arena_jb_u4(dst, v);
        return true;
    }
    if v < 100000000 {
        let hi = v / 10000;
        arena_jb_u4(dst, hi);
        arena_jb_u4_pad(dst, v - hi * 10000);
        return true;
    }
    if v < 1000000000000 {
        let hi = v / 100000000;
        let rem = v - hi * 100000000;
        let mid = rem / 10000;
        arena_jb_u4(dst, hi);
        arena_jb_u4_pad(dst, mid);
        arena_jb_u4_pad(dst, rem - mid * 10000);
        return true;
    }
    return false;
}

// Fused copy + live RFC 8259 escape check into fixed JSON output slice (zero bounds checks, zero double read).
checkfree inline fn arena_jb_str(dst: u8[:]&, s: const u8[:]) -> bool {
    let n = s.len;
    let need = n + 2;
    if need < 2 || need > dst.len { return false; }
    dst[0] = '"';
    let mid = dst[1..1 + n];
    if mid.len != n { return false; }
    for ch, k in s {
        if ch < 32 || ch == '"' || ch == 92 { return false; }
        mid[k] = ch;
    }
    dst[1 + n] = '"';
    dst = dst[need..];
    return true;
}

fn arena_fmt_i64_slow(out: u8[>..<]&, v: i64) {
    var buf: u8[24] = [0; 24];
    var p: i64 = 24;
    let neg = v < 0;
    var u: u64 = if neg { (~(v as! u64)) + 1 } else { v as! u64 };
    while u >= 100 {
        let r = ((u % 100) as i64) * 2;
        u = u / 100;
        p -= 2;
        buf[p] = ARENA_DPAIRS[r];
        buf[p + 1] = ARENA_DPAIRS[r + 1];
    }
    if u >= 10 {
        let r = (u as i64) * 2;
        p -= 2;
        buf[p] = ARENA_DPAIRS[r];
        buf[p + 1] = ARENA_DPAIRS[r + 1];
    } else {
        p--;
        buf[p] = '0' + (u as! u8);
    }
    if neg { p--; buf[p] = '-'; }
    out.append(buf[p..24]);
}

inline fn arena_fmt_i64(out: u8[>..<]&, v: i64) {
    if v >= 0 && v < 100 {
        if v < 10 {
            out.push('0' + (v as! u8));
        } else {
            let k = v * 2;
            out.push(ARENA_DPAIRS[k]);
            out.push(ARENA_DPAIRS[k + 1]);
        }
        return;
    }
    arena_fmt_i64_slow(out, v);
}

fn arena_fmt_str_esc(out: u8[>..<]&, s: const u8[:]) {
    var tmp: u8[>..] = [];
    json::format_string(tmp, s);
    out.append(tmp[..]);
}

inline fn arena_fmt_str(out: u8[>..<]&, s: const u8[:]) {
    if find_any(s, arena_jesc_bs) < 0 {
        out.push('"');
        out.append(s);
        out.push('"');
        return;
    }
    arena_fmt_str_esc(out, s);
}

fn arena_intern(s: const u8[:]) -> ArenaStr {
    let off = arena_str_pool.len;
    arena_str_pool.append(s);
    return ArenaStr { off: off, len: s.len };
}

fn arena_init_jesc() {
    if arena_jesc_ok { return; }
    var m: bool[256] = [false; 256];
    for i in 32 { m[i] = true; }
    m['"'] = true;
    m[92] = true;
    arena_jesc_bs = byte_set(m);
    arena_jesc_ok = true;
}

fn arena_ensure_dataset() {
    if arena_loaded { return; }
    arena_loaded = true;
    arena_init_jesc();
    arena_item_count = 0;
    var stage: i32 = 0;
    let got = io_slurp("/data/dataset.json", arena_raw, stage);
    if got <= 0 || arena_raw.len == 0 { return; }
    var jr = json::reader(arena_raw);
    json::each_element(jr) {
        if arena_item_count < ARENA_MAX_ITEMS {
            var it = ArenaItem {};
            json::each_member(jr) { key =>
                if key == "id" {
                    it.id = json::read_int(jr);
                } else if key == "price" {
                    it.price = json::read_int(jr);
                } else if key == "quantity" {
                    it.quantity = json::read_int(jr);
                } else if key == "active" {
                    it.active = json::read_bool(jr);
                } else if key == "name" {
                    it.name = arena_intern(json::read_string(jr, arena_scratch));
                } else if key == "category" {
                    it.category = arena_intern(json::read_string(jr, arena_scratch));
                } else if key == "tags" {
                    json::each_element(jr) {
                        let tg = arena_intern(json::read_string(jr, arena_scratch));
                        if it.ntags < ARENA_MAX_TAGS {
                            it.tag_off[it.ntags] = tg.off;
                            it.tag_len[it.ntags] = tg.len;
                            it.ntags++;
                        }
                    };
                } else if key == "rating" {
                    json::each_member(jr) { rk =>
                        if rk == "score" { it.score = json::read_int(jr); }
                        else if rk == "count" { it.rating_count = json::read_int(jr); }
                        else { json::skip(jr); }
                    };
                } else {
                    json::skip(jr);
                }
            };
            arena_items[arena_item_count] = it;
            arena_item_count++;
        } else {
            json::skip(jr);
        }
    };
    if !json::finish(jr) { arena_item_count = 0; }
}

// ---- query string & integer parsing ----

fn arena_parse_int(s: const u8[:]) -> i64 {
    var p: i64 = 0;
    while p < s.len && (s[p] == ' ' || s[p] == 9 || s[p] == 13 || s[p] == 10) { p++; }
    var neg = false;
    if p < s.len && s[p] == '-' { neg = true; p++; }
    var n: i64 = 0;
    while p < s.len && s[p] >= '0' && s[p] <= '9' {
        if n < 900000000000000000 { n = n * 10 + (s[p] - '0') as i64; }
        p++;
    }
    return if neg { -n } else { n };
}

fn arena_parse_nonneg(s: const u8[:]) -> i64 {
    if s.len == 0 { return -1; }
    var n: i64 = 0;
    for i in s.len {
        let ch = s[i];
        if ch < '0' || ch > '9' { return -1; }
        n = n * 10 + (ch - '0') as i64;
        if n > 600000 { return 600000; }
    }
    return n;
}

fn arena_sum_args(args: const u8[:]) -> i64 {
    if args.len == 0 { return 0; }
    var sum: u64 = 0;
    var p: i64 = 0;
    while p < args.len {
        var eq = p;
        while eq < args.len && args[eq] != '=' { eq++; }
        if eq >= args.len { break; }
        let v = eq + 1;
        var amp = v;
        while amp < args.len && args[amp] != '&' { amp++; }
        sum += arena_parse_int(args[v..amp]) as! u64;
        p = if amp < args.len { amp + 1 } else { args.len };
    }
    return sum as! i64;
}

fn arena_arg_m(args: const u8[:]) -> i64 {
    if args.len == 0 { return 1; }
    var p: i64 = 0;
    while p < args.len {
        var eq = p;
        while eq < args.len && args[eq] != '=' { eq++; }
        if eq >= args.len { break; }
        let v = eq + 1;
        var amp = v;
        while amp < args.len && args[amp] != '&' { amp++; }
        if eq - p == 1 && args[p] == 'm' { return arena_parse_int(args[v..amp]); }
        p = if amp < args.len { amp + 1 } else { args.len };
    }
    return 1;
}

// ---- response helpers ----

fn arena_send_resp(r: Req&, status: i64, ctype: const u8[:], body: const u8[:]) -> i64 {
    if r.method == M_HEAD { r.header_only = true; }
    r.o_status = status;
    r.o_clen = body.len;
    r.o_ctype = rq_add(r, ctype);
    var done = false;
    let rc = hm_send_header(r, done);
    if done { return rc; }
    if !r.header_only { ho_buf.append(body); }
    return RC_OK;
}

fn arena_send_spec_headers(r: Req&) -> i64 {
    arena_hdr_buf.clear();
    hv_headers(r) { hn, hval =>
        arena_hdr_buf.append(hn);
        arena_hdr_buf.append(": ");
        arena_hdr_buf.append(hval);
        arena_hdr_buf.push('\n');
    };
    return arena_send_resp(r, 200, "text/plain", arena_hdr_buf[..]);
}

// ---- unary gRPC: benchmark.BenchmarkService/GetSum (SumRequest -> SumReply) ----

fn arena_read_varint(buf: const u8[:], pos: i64&, lim: i64, out: u64&) -> bool {
    var val: u64 = 0;
    var shift: u64 = 0;
    while pos < lim {
        let b = buf[pos] as u64;
        pos++;
        val = val | ((b & 0x7f) << shift);
        if (b & 0x80) == 0 { out = val; return true; }
        shift += 7;
        if shift >= 64 { return false; }
    }
    return false;
}

fn arena_write_varint(out: u8[>..<]&, v0: u64) {
    var v = v0;
    loop {
        if v < 0x80 { out.push(v as u8); break; }
        out.push(((v & 0x7f) | 0x80) as u8);
        v = v >> 7;
    }
}

fn arena_handle_grpc_sum(r: Req&, body: const u8[:]) -> i64 {
    var a: i64 = 0;
    var b: i64 = 0;
    if body.len >= 5 && body[0] == 0 {
        let plen = ((body[1] as i64) << 24) | ((body[2] as i64) << 16) | ((body[3] as i64) << 8) | (body[4] as i64);
        var lim = 5 + plen;
        if lim > body.len { lim = body.len; }
        var p: i64 = 5;
        while p < lim {
            var tag: u64 = 0;
            if !arena_read_varint(body, p, lim, tag) { break; }
            let fnum = tag >> 3;
            let wt = tag & 7;
            if wt == 0 {
                var val: u64 = 0;
                if !arena_read_varint(body, p, lim, val) { break; }
                let sv = ((val as! u32) as! i32) as i64;
                if fnum == 1 { a = sv; }
                else if fnum == 2 { b = sv; }
            } else if wt == 1 {
                p += 8;
            } else if wt == 2 {
                var slen: u64 = 0;
                if !arena_read_varint(body, p, lim, slen) { break; }
                if slen > (lim - p) as u64 { break; }
                p += slen as i64;
            } else if wt == 5 {
                p += 4;
            } else {
                break;
            }
        }
    }
    let res = (a + b) as! i32;
    arena_num_buf.clear();
    // 5-byte gRPC frame header (flag=0, big-endian length filled below)
    arena_num_buf.push(0);
    arena_num_buf.push(0);
    arena_num_buf.push(0);
    arena_num_buf.push(0);
    arena_num_buf.push(0);
    // Protobuf SumReply: field 1 (int32 result), wire type 0 (varint) => tag 0x08
    arena_num_buf.push(8);
    arena_write_varint(arena_num_buf, (res as i64) as! u64);
    let mlen = arena_num_buf.len - 5;
    arena_num_buf[1] = ((mlen >> 24) & 0xff) as u8;
    arena_num_buf[2] = ((mlen >> 16) & 0xff) as u8;
    arena_num_buf[3] = ((mlen >> 8) & 0xff) as u8;
    arena_num_buf[4] = (mlen & 0xff) as u8;
    return arena_send_resp(r, 200, "application/grpc", arena_num_buf[..]);
}

// ---- GET /json/{count}?m={multiplier} (live per-request struct serialization) ----

checkfree fn arena_json_serialize_fast(count: i64, m: i64, pool: const u8[:], buf: u8[:]) -> i64 {
    if buf.len < 256 { return -1; }
    var dst = buf;
    if !arena_jb_lit(dst, "{\"items\":[") { return -1; }
    for i in count {
        if i < 0 || i >= 64 || dst.len < 256 { return -1; }
        let it .= arena_items[i];
        if i > 0 { if !arena_jb_lit(dst, ",{\"id\":") { return -1; } }
        else { if !arena_jb_lit(dst, "{\"id\":") { return -1; } }
        if !arena_jb_i64(dst, it.id) { return -1; }
        if !arena_jb_lit(dst, ",\"name\":") { return -1; }
        let no = it.name.off; let ne = no + it.name.len;
        if no < 0 || ne < no || ne > pool.len || !arena_jb_str(dst, pool[no..ne]) { return -1; }
        if !arena_jb_lit(dst, ",\"category\":") { return -1; }
        let co = it.category.off; let ce = co + it.category.len;
        if co < 0 || ce < co || ce > pool.len || !arena_jb_str(dst, pool[co..ce]) { return -1; }
        if !arena_jb_lit(dst, ",\"price\":") { return -1; }
        if !arena_jb_i64(dst, it.price) { return -1; }
        if !arena_jb_lit(dst, ",\"quantity\":") { return -1; }
        if !arena_jb_i64(dst, it.quantity) { return -1; }
        if it.active { if !arena_jb_lit(dst, ",\"active\":true,\"tags\":[") { return -1; } }
        else { if !arena_jb_lit(dst, ",\"active\":false,\"tags\":[") { return -1; } }
        let nt = it.ntags;
        if nt < 0 || nt > 8 { return -1; }
        for t in nt {
            if t > 0 {
                if dst.len < 1 { return -1; }
                arena_jb_ch(dst, ',');
            }
            let to = it.tag_off[t];
            let te = to + it.tag_len[t];
            if to < 0 || te < to || te > pool.len || !arena_jb_str(dst, pool[to..te]) { return -1; }
        }
        if !arena_jb_lit(dst, "],\"rating\":{\"score\":") { return -1; }
        if !arena_jb_i64(dst, it.score) { return -1; }
        if !arena_jb_lit(dst, ",\"count\":") { return -1; }
        if !arena_jb_i64(dst, it.rating_count) { return -1; }
        if !arena_jb_lit(dst, "},\"total\":") { return -1; }
        let total = (((it.price as! u64) * (it.quantity as! u64) * (m as! u64)) as! i64);
        if !arena_jb_i64(dst, total) { return -1; }
        if dst.len < 1 { return -1; }
        arena_jb_ch(dst, '}');
    }
    if dst.len < 36 { return -1; }
    if !arena_jb_lit(dst, "],\"count\":") { return -1; }
    if !arena_jb_i64(dst, count) { return -1; }
    if dst.len < 1 { return -1; }
    arena_jb_ch(dst, '}');
    return buf.len - dst.len;
}

fn arena_json_serialize_slow(count: i64, m: i64, out: u8[>..<]&) {
    if !arena_jesc_ok { arena_init_jesc(); }
    out.clear();
    out.append("{\"items\":[");
    for i in count {
        let it .= arena_items[i];
        if i > 0 { out.append(",{\"id\":"); } else { out.append("{\"id\":"); }
        arena_fmt_i64(out, it.id);
        out.append(",\"name\":");
        arena_fmt_str(out, arena_str_pool[it.name.off..it.name.off + it.name.len]);
        out.append(",\"category\":");
        arena_fmt_str(out, arena_str_pool[it.category.off..it.category.off + it.category.len]);
        out.append(",\"price\":");
        arena_fmt_i64(out, it.price);
        out.append(",\"quantity\":");
        arena_fmt_i64(out, it.quantity);
        if it.active { out.append(",\"active\":true,\"tags\":["); }
        else { out.append(",\"active\":false,\"tags\":["); }
        for t in it.ntags {
            if t > 0 { out.push(','); }
            let to = it.tag_off[t];
            let tl = it.tag_len[t];
            arena_fmt_str(out, arena_str_pool[to..to + tl]);
        }
        out.append("],\"rating\":{\"score\":");
        arena_fmt_i64(out, it.score);
        out.append(",\"count\":");
        arena_fmt_i64(out, it.rating_count);
        out.append("},\"total\":");
        let total = (((it.price as! u64) * (it.quantity as! u64) * (m as! u64)) as! i64);
        arena_fmt_i64(out, total);
        out.push('}');
    }
    out.append("],\"count\":");
    arena_fmt_i64(out, count);
    out.push('}');
}

fn arena_json_serialize(count: i64, m: i64, out: u8[>..<]&) {
    if arena_jbuf.len < 32768 { arena_jbuf.resize(32768, 0); }
    let n = arena_json_serialize_fast(count, m, arena_str_pool[..], arena_jbuf[..]);
    if n > 0 {
        out.clear();
        out.append(arena_jbuf[..n]);
        return;
    }
    arena_json_serialize_slow(count, m, out);
}

fn arena_parse_json_count(uri: const u8[:]) -> i64 {
    if uri.len <= 6 { return -1; }
    var count: i64 = 0;
    for i in 6..uri.len {
        let ch = uri[i];
        if ch < '0' || ch > '9' { return -1; }
        count = count * 10 + (ch - '0') as i64;
        if count > ARENA_MAX_ITEMS { return -1; }
    }
    return count;
}

fn arena_json_handler(r: Req&, uri: const u8[:]) -> i64 {
    let drc = hn_discard_body(r);
    if drc != 0 { return drc; }
    arena_ensure_dataset();
    if arena_item_count == 0 {
        return arena_send_resp(r, 500, "text/plain", "dataset unavailable");
    }
    let count = arena_parse_json_count(uri);
    if count < 1 || count > arena_item_count {
        return arena_send_resp(r, 400, "text/plain", "Bad Request");
    }
    let m = arena_arg_m(rq_s(r, r.args));
    arena_json_serialize(count, m, arena_json_buf);
    return arena_send_resp(r, 200, "application/json", arena_json_buf[..]);
}

// Zero-alloc fast-sync dynamic hook invoked directly from H1/TLS/H2/H3 fast paths (L.fast_dyn).
fn arena_fast_dyn(method: i64, uri: const u8[:], args: const u8[:], req_body: const u8[:],
                  out_status: i64&, out_ct: u8[..64]&, out_body: u8[>..<]&) -> bool {
    if uri == "/baseline2" {
        if method != M_GET { return false; }
        out_body.clear();
        arena_fmt_i64(out_body, arena_sum_args(args));
        out_status = 200;
        out_ct.clear();
        out_ct.append("text/plain");
        return true;
    }
    if uri == "/baseline11" {
        if method != M_GET && method != M_POST { return false; }
        var sum = arena_sum_args(args);
        if method == M_POST { sum += arena_parse_int(req_body); }
        out_body.clear();
        arena_fmt_i64(out_body, sum);
        out_status = 200;
        out_ct.clear();
        out_ct.append("text/plain");
        return true;
    }
    if uri.len > 6 && uri[..6] == "/json/" {
        if method != M_GET { return false; }
        arena_ensure_dataset();
        if arena_item_count == 0 { return false; }
        let count = arena_parse_json_count(uri);
        if count < 1 || count > arena_item_count { return false; }
        let m = arena_arg_m(args);
        arena_json_serialize(count, m, out_body);
        out_status = 200;
        out_ct.clear();
        out_ct.append("application/json");
        return true;
    }
    return false;
}

// ---- fast inline body parse for already-buffered small POST /baseline11 ----
// Returns true and writes parsed body bytes into arena_echo_buf only when the
// entire HTTP/1.1 body (CL or simple chunked without trailers/extensions) is
// already buffered in c.ib. On any partial, large, or unusual framing, returns
// false without modifying c.in_pos so UM_ARENA handles it via the full reader.

fn arena_try_inline_post(r: Req&) -> bool {
    var c .= hn_conns.items[r.conn];
    if c.h2s >= 0 || c.h3s >= 0 || r.sr >= 0 || r.h_expect.off >= 0 { return false; }
    if !r.chunked {
        if r.content_length_n < 0 || r.content_length_n > 256 { return false; }
        if c.cl_left != r.content_length_n { return false; }
        let have = c.ib_len - c.in_pos;
        if have < c.cl_left { return false; }
        arena_echo_buf.clear();
        if c.cl_left > 0 {
            arena_echo_buf.append(hn_mem.items[c.ib_off + c.in_pos..c.ib_off + c.in_pos + c.cl_left]);
            c.in_pos += c.cl_left;
            c.cl_left = 0;
        }
        r.discard_body = true;
        r.lingering_close = false;
        return true;
    }
    // Chunked: scan chunks completely within c.ib[c.in_pos..c.ib_len].
    var pos = c.in_pos;
    let lim = c.ib_len;
    arena_echo_buf.clear();
    loop {
        if pos >= lim { return false; }
        var sz: i64 = 0;
        var digits = 0;
        while pos < lim {
            let d = hn_hex(hn_mem.items[c.ib_off + pos]);
            if d < 0 { break; }
            sz = sz * 16 + d;
            digits++;
            pos++;
            if sz > 256 || digits > 8 { return false; }
        }
        if digits == 0 || pos + 1 >= lim { return false; }
        if hn_mem.items[c.ib_off + pos] != 13 || hn_mem.items[c.ib_off + pos + 1] != 10 { return false; }
        pos += 2;
        if sz == 0 {
            if pos + 1 >= lim { return false; }
            if hn_mem.items[c.ib_off + pos] != 13 || hn_mem.items[c.ib_off + pos + 1] != 10 { return false; }
            pos += 2;
            c.in_pos = pos;
            r.ck_state = 100;
            r.discard_body = true;
            r.lingering_close = false;
            return true;
        }
        if pos + sz + 2 > lim { return false; }
        if arena_echo_buf.len + sz > 256 { return false; }
        arena_echo_buf.append(hn_mem.items[c.ib_off + pos..c.ib_off + pos + sz]);
        pos += sz;
        if hn_mem.items[c.ib_off + pos] != 13 || hn_mem.items[c.ib_off + pos + 1] != 10 { return false; }
        pos += 2;
    }
    return false;
}

// ---- async request body completion callback (UM_ARENA) ----

fn arena_post_finish(idx: i64, ui: i64) {
    var c .= hn_conns.items[idx];
    var r .= cq(c);
    var u .= up_pool.items[ui];
    arena_echo_buf.clear();
    if u.cb_spill && u.cb_fd >= 0 && u.cb_flen > 0 {
        var pos: i64 = 0;
        var tmp: u8[8192] = [0; 8192];
        while pos < u.cb_flen {
            var want = u.cb_flen - pos;
            if want > 8192 { want = 8192; }
            let got = hio_pread(u.cb_fd, tmp[..want], pos);
            if got <= 0 { break; }
            arena_echo_buf.append(tmp[..got]);
            pos += got;
        }
    } else if u.cb_len > 0 {
        arena_echo_buf.append(hn_mem.items[u.cb_off..u.cb_off + u.cb_len]);
    }
    let uri = rq_s(r, r.uri);
    u.phase = UP_DONE;
    hn_untimer(c);
    ho_reset();
    if uri == "/echo" || (uri == "/spec" && r.method == M_POST) {
        let rc = arena_send_resp(r, 200, "application/octet-stream", arena_echo_buf[..]);
        up_client_run(idx, rc);
        return;
    }
    if uri == "/spec" && r.method == M_OPTIONS {
        let _ = oh_push(r, "Allow", "GET, HEAD, POST, OPTIONS");
        let rc = arena_send_resp(r, 200, "text/plain", "");
        up_client_run(idx, rc);
        return;
    }
    if uri == "/spec/headers" {
        let rc = arena_send_spec_headers(r);
        up_client_run(idx, rc);
        return;
    }
    if uri == "/benchmark.BenchmarkService/GetSum" {
        let rc = arena_handle_grpc_sum(r, arena_echo_buf[..]);
        up_client_run(idx, rc);
        return;
    }
    let sum = arena_sum_args(rq_s(r, r.args)) + arena_parse_int(arena_echo_buf[..]);
    arena_num_buf.clear();
    format(arena_num_buf, sum);
    let rc = arena_send_resp(r, 200, "text/plain", arena_num_buf[..]);
    up_client_run(idx, rc);
}

fn arena_start_body(r: Req&) -> i64 {
    let ui = up_get(r.conn);
    var u .= up_pool.items[ui];
    u.loc = r.loc;
    u.phase = UP_IDLE;
    u.module = UM_ARENA;
    return RC_UPSTREAM;
}

// ---- RFC 6455 WebSocket echo (/ws: echo-ws, echo-ws-pipeline, echo-ws-limited) ----

inline fn arena_tolower(ch: u8) -> u8 {
    return if ch >= 'A' && ch <= 'Z' { ch + 32 } else { ch };
}

fn arena_ieq(a: const u8[:], b: const u8[:]) -> bool {
    if a.len != b.len { return false; }
    for i in a.len {
        if arena_tolower(a[i]) != arena_tolower(b[i]) { return false; }
    }
    return true;
}

fn arena_has_token_ci(val: const u8[:], tok: const u8[:]) -> bool {
    var p: i64 = 0;
    while p < val.len {
        while p < val.len && (val[p] == ' ' || val[p] == 9 || val[p] == ',') { p++; }
        let s = p;
        while p < val.len && val[p] != ',' { p++; }
        var e = p;
        while e > s && (val[e - 1] == ' ' || val[e - 1] == 9) { e--; }
        if e > s && arena_ieq(val[s..e], tok) { return true; }
    }
    return false;
}

fn arena_ws_append_ob(c: Conn&, src: const u8[:]) {
    if src.len == 0 { return; }
    if c.ob_pos > 0 && c.ob_pos < c.ob_len {
        let rem = c.ob_len - c.ob_pos;
        hn_mem.items[c.ob_off..c.ob_off + rem].move_from(hn_mem.items[c.ob_off + c.ob_pos..c.ob_off + c.ob_len]);
        c.ob_len = rem;
        c.ob_pos = 0;
    } else if c.ob_pos == c.ob_len {
        c.ob_pos = 0;
        c.ob_len = 0;
    }
    if c.ob_len + src.len > c.ob_cap {
        hn_grow(c.ob_off, c.ob_cap, c.ob_len + src.len);
    }
    hn_mem.items[c.ob_off + c.ob_len..c.ob_off + c.ob_len + src.len].move_from(src);
    c.ob_len += src.len;
}

fn arena_ws_flush_ob(idx: i64) -> i64 {
    // 1 all flushed, 0 E_AGAIN (pending in c.ob), -1 fatal error (connection closed)
    var c .= hn_conns.items[idx];
    while c.ob_pos < c.ob_len {
        let n = cn_write(c, hn_mem.items[c.ob_off + c.ob_pos..c.ob_off + c.ob_len]);
        if n > 0 {
            c.ob_pos += n;
        } else if n < 0 && -n == E_AGAIN {
            return 0;
        } else {
            c.err = true;
            hn_close(idx);
            return -1;
        }
    }
    c.ob_pos = 0;
    c.ob_len = 0;
    return 1;
}

fn arena_ws_write_out(idx: i64) -> i64 {
    // Sends arena_ws_out directly through cn_write, spilling any unsent tail into c.ob.
    if arena_ws_out.len == 0 { return 1; }
    var c .= hn_conns.items[idx];
    if c.ob_pos < c.ob_len {
        arena_ws_append_ob(c, arena_ws_out[..]);
        return arena_ws_flush_ob(idx);
    }
    let n = cn_write(c, arena_ws_out[..]);
    if n == arena_ws_out.len { return 1; }
    if n >= 0 {
        arena_ws_append_ob(c, arena_ws_out[n..]);
        return 0;
    }
    if -n == E_AGAIN {
        arena_ws_append_ob(c, arena_ws_out[..]);
        return 0;
    }
    c.err = true;
    hn_close(idx);
    return -1;
}

checkfree fn arena_ws_xor(dst: u8[:], src: const u8[:], m0: u8, m1: u8, m2: u8, m3: u8) {
    let n = if dst.len < src.len { dst.len } else { src.len };
    var k: i64 = 0;
    while k + 4 <= n {
        dst[k] = src[k] ^ m0;
        dst[k + 1] = src[k + 1] ^ m1;
        dst[k + 2] = src[k + 2] ^ m2;
        dst[k + 3] = src[k + 3] ^ m3;
        k += 4;
    }
    if k < n { dst[k] = src[k] ^ m0; k++; }
    if k < n { dst[k] = src[k] ^ m1; k++; }
    if k < n { dst[k] = src[k] ^ m2; }
}

inline fn arena_ws_append_hdr(out: u8[>..<]&, b0: u8, plen: i64) {
    out.push(b0);
    if plen < 126 {
        out.push(plen as u8);
    } else if plen < 65536 {
        out.push(126);
        out.push(((plen >> 8) & 0xff) as u8);
        out.push((plen & 0xff) as u8);
    } else {
        out.push(127);
        out.push(((plen >> 56) & 0xff) as u8);
        out.push(((plen >> 48) & 0xff) as u8);
        out.push(((plen >> 40) & 0xff) as u8);
        out.push(((plen >> 32) & 0xff) as u8);
        out.push(((plen >> 24) & 0xff) as u8);
        out.push(((plen >> 16) & 0xff) as u8);
        out.push(((plen >> 8) & 0xff) as u8);
        out.push((plen & 0xff) as u8);
    }
}

fn arena_ws_upgrade(r: Req&) -> i64 {
    var c .= hn_conns.items[r.conn];
    if r.method != M_GET || r.http_version < 1001 || c.h2s >= 0 || c.h3s >= 0 || r.sr >= 0 {
        let drc = hn_discard_body(r);
        if drc != 0 { return drc; }
        return arena_send_resp(r, 400, "text/plain", "Bad Request");
    }
    var has_upg = false;
    var has_conn = false;
    var has_ver = false;
    arena_ws_key.clear();
    hv_headers(r) { hn, hval =>
        if arena_ieq(hn, "upgrade") {
            if arena_has_token_ci(hval, "websocket") { has_upg = true; }
        } else if arena_ieq(hn, "connection") {
            if arena_has_token_ci(hval, "upgrade") { has_conn = true; }
        } else if arena_ieq(hn, "sec-websocket-key") {
            var s: i64 = 0;
            var e = hval.len;
            while s < e && (hval[s] == ' ' || hval[s] == 9) { s++; }
            while e > s && (hval[e - 1] == ' ' || hval[e - 1] == 9) { e--; }
            if e > s && e - s <= 128 {
                arena_ws_key.clear();
                arena_ws_key.append(hval[s..e]);
            }
        } else if arena_ieq(hn, "sec-websocket-version") {
            var s: i64 = 0;
            var e = hval.len;
            while s < e && (hval[s] == ' ' || hval[s] == 9) { s++; }
            while e > s && (hval[e - 1] == ' ' || hval[e - 1] == 9) { e--; }
            if e - s == 2 && hval[s] == '1' && hval[s + 1] == '3' { has_ver = true; }
        }
    };
    if !has_upg || !has_conn || !has_ver || arena_ws_key.len == 0 {
        let drc = hn_discard_body(r);
        if drc != 0 { return drc; }
        return arena_send_resp(r, 400, "text/plain", "Bad Request");
    }
    arena_ws_tmp.clear();
    arena_ws_tmp.append(arena_ws_key[..]);
    arena_ws_tmp.append("258EAFA5-E914-47DA-95CA-C5AB0DC85B11");
    var sha: u8[20] = [0; 20];
    let _ = hio_digest(1, arena_ws_tmp[..], sha[..]);
    arena_ws_b64.clear();
    ab_b64_encode(sha[..], arena_ws_b64);
    arena_ws_out.clear();
    arena_ws_out.append("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ");
    arena_ws_out.append(arena_ws_b64[..]);
    arena_ws_out.append("\r\n\r\n");
    return RC_WS;
}

fn arena_ws_enter(idx: i64) {
    var c .= hn_conns.items[idx];
    if c.held > 0 { let _ = pf_flush_held(c); c.held = 0; }
    let left = c.ib_len - c.in_pos;
    if left > 0 && c.in_pos > 0 {
        hn_mem.items[c.ib_off..c.ib_off + left].move_from(hn_mem.items[c.ib_off + c.in_pos..c.ib_off + c.ib_len]);
    }
    c.ib_len = if left > 0 { left } else { 0 };
    c.in_pos = 0;
    c.cl_left = 0;
    c.has_req = false;
    hn_req_free(c);
    hn_free_run(c.ab_off, c.ab_cap);
    oh_free(c);
    c.st = CS_WS;
    c.close_when_sent = false;
    pf_nodelay(c);
    hn_timer(c, idx, 65000);
    let wrc = arena_ws_write_out(idx);
    if wrc <= 0 { return; }
    var c2 .= hn_conns.items[idx];
    if c2.ib_len > 0 || c2.rready || cn_has_pending(c2) {
        if cn_has_pending(c2) { c2.rready = true; }
        arena_ws_event(idx);
    }
}

fn arena_ws_event(idx: i64) {
    var c .= hn_conns.items[idx];
    if c.st != CS_WS { return; }
    if c.ob_pos < c.ob_len {
        let frc = arena_ws_flush_ob(idx);
        if frc <= 0 { return; }
        if c.close_when_sent { hn_close(idx); return; }
    }
    if c.deadline == 0 || c.deadline - ht_mono < 30000 {
        hn_timer(c, idx, 65000);
    }
    var passes = 0;
    loop {
        if c.rready {
            if c.ib_cap == 0 {
                hn_grow(c.ib_off, c.ib_cap, 4096);
            } else if c.ib_len >= c.ib_cap && c.ib_cap < 1048576 {
                var nc = c.ib_cap * 2;
                if nc > 1048576 { nc = 1048576; }
                hn_grow(c.ib_off, c.ib_cap, nc);
            }
            let avail = c.ib_cap - c.ib_len;
            if avail > 0 {
                let n = cn_read(c, hn_mem.items[c.ib_off + c.ib_len..c.ib_off + c.ib_cap]);
                if n > 0 {
                    c.ib_len += n;
                    if n < avail && !cn_has_pending(c) { c.rready = false; }
                } else if n == 0 {
                    c.eof = true;
                    c.rready = false;
                } else if -n == E_AGAIN {
                    c.rready = false;
                } else {
                    c.err = true;
                    hn_close(idx);
                    return;
                }
            }
        }
        arena_ws_out.clear();
        var pos: i64 = 0;
        var proto_err = false;
        let ib_base = c.ib_off;
        let ib_end = c.ib_len;
        while pos + 2 <= ib_end {
            let b0 = hn_mem.items[ib_base + pos];
            let b1 = hn_mem.items[ib_base + pos + 1];
            let op = b0 & 0x0f;
            let masked = (b1 & 0x80) != 0;
            var plen: i64 = (b1 & 0x7f) as i64;
            var hlen: i64 = 2;
            if plen == 126 {
                if pos + 4 > ib_end { break; }
                plen = ((hn_mem.items[ib_base + pos + 2] as i64) << 8)
                     | (hn_mem.items[ib_base + pos + 3] as i64);
                hlen = 4;
            } else if plen == 127 {
                if pos + 10 > ib_end { break; }
                if (hn_mem.items[ib_base + pos + 2] & 0x80) != 0 { proto_err = true; break; }
                plen = ((hn_mem.items[ib_base + pos + 2] as i64) << 56)
                     | ((hn_mem.items[ib_base + pos + 3] as i64) << 48)
                     | ((hn_mem.items[ib_base + pos + 4] as i64) << 40)
                     | ((hn_mem.items[ib_base + pos + 5] as i64) << 32)
                     | ((hn_mem.items[ib_base + pos + 6] as i64) << 24)
                     | ((hn_mem.items[ib_base + pos + 7] as i64) << 16)
                     | ((hn_mem.items[ib_base + pos + 8] as i64) << 8)
                     | (hn_mem.items[ib_base + pos + 9] as i64);
                hlen = 10;
            }
            if plen < 0 || plen > 16777216 { proto_err = true; break; }
            let moff = pos + hlen;
            let poff = moff + (if masked { 4 } else { 0 });
            if poff + plen > ib_end {
                if poff + plen > c.ib_cap && poff + plen <= 16777230 {
                    hn_grow(c.ib_off, c.ib_cap, poff + plen);
                }
                break;
            }
            if op == 0x8 {
                var clen = plen;
                if clen > 125 { clen = 125; }
                arena_ws_append_hdr(arena_ws_out, 0x88, clen);
                if masked {
                    let m0 = hn_mem.items[ib_base + moff];
                    let m1 = hn_mem.items[ib_base + moff + 1];
                    let m2 = hn_mem.items[ib_base + moff + 2];
                    let m3 = hn_mem.items[ib_base + moff + 3];
                    var k: i64 = 0;
                    while k < clen {
                        let mk = if (k & 3) == 0 { m0 } else if (k & 3) == 1 { m1 } else if (k & 3) == 2 { m2 } else { m3 };
                        arena_ws_out.push(hn_mem.items[ib_base + poff + k] ^ mk);
                        k++;
                    }
                } else if clen > 0 {
                    arena_ws_out.append(hn_mem.items[ib_base + poff..ib_base + poff + clen]);
                }
                c.close_when_sent = true;
                pos = poff + plen;
                break;
            } else if op == 0xA {
                pos = poff + plen;
                continue;
            } else if op == 0x9 || op == 0x1 || op == 0x2 || op == 0x0 {
                let out_b0: u8 = if op == 0x9 { 0x8a } else { b0 };
                arena_ws_append_hdr(arena_ws_out, out_b0, plen);
                if masked {
                    let m0 = hn_mem.items[ib_base + moff];
                    let m1 = hn_mem.items[ib_base + moff + 1];
                    let m2 = hn_mem.items[ib_base + moff + 2];
                    let m3 = hn_mem.items[ib_base + moff + 3];
                    let pbase = ib_base + poff;
                    if plen == 5 {
                        arena_ws_out.push(hn_mem.items[pbase] ^ m0);
                        arena_ws_out.push(hn_mem.items[pbase + 1] ^ m1);
                        arena_ws_out.push(hn_mem.items[pbase + 2] ^ m2);
                        arena_ws_out.push(hn_mem.items[pbase + 3] ^ m3);
                        arena_ws_out.push(hn_mem.items[pbase + 4] ^ m0);
                    } else if plen > 0 {
                        let dst_off = arena_ws_out.len;
                        arena_ws_out.resize(dst_off + plen, 0);
                        arena_ws_xor(arena_ws_out[dst_off..dst_off + plen], hn_mem.items[pbase..pbase + plen], m0, m1, m2, m3);
                    }
                } else if plen > 0 {
                    arena_ws_out.append(hn_mem.items[ib_base + poff..ib_base + poff + plen]);
                }
                pos = poff + plen;
            } else {
                proto_err = true;
                break;
            }
        }
        if pos > 0 {
            let rem = c.ib_len - pos;
            if rem > 0 {
                hn_mem.items[c.ib_off..c.ib_off + rem].move_from(hn_mem.items[c.ib_off + pos..c.ib_off + c.ib_len]);
            }
            c.ib_len = rem;
        }
        if proto_err {
            c.err = true;
            hn_close(idx);
            return;
        }
        if arena_ws_out.len > 0 {
            let wrc = arena_ws_write_out(idx);
            if wrc <= 0 { return; }
        }
        if c.close_when_sent || c.eof {
            hn_close(idx);
            return;
        }
        if !c.rready { return; }
        passes++;
        if passes >= 8 {
            hn_yield_push(idx, c.gen);
            return;
        }
    }
}

// ---- main location handler ----

fn arena_handler(r: Req&) -> i64 {
    let uri = rq_s(r, r.uri);
    if uri == "/ws" {
        return arena_ws_upgrade(r);
    }
    if uri == "/spec" {
        if r.method == M_POST {
            return arena_start_body(r);
        }
        if r.method == M_OPTIONS {
            if r.chunked || r.content_length_n > 0 {
                return arena_start_body(r);
            }
            let _ = oh_push(r, "Allow", "GET, HEAD, POST, OPTIONS");
            return arena_send_resp(r, 200, "text/plain", "");
        }
        if r.method == M_GET || r.method == M_HEAD {
            let drc = hn_discard_body(r);
            if drc != 0 { return drc; }
            return arena_send_resp(r, 200, "text/plain", "spec ok");
        }
        let drc = hn_discard_body(r);
        if drc != 0 { return drc; }
        return arena_send_resp(r, 405, "text/plain", "Method Not Allowed");
    }
    if uri == "/spec/headers" {
        if r.method == M_POST {
            return arena_start_body(r);
        }
        if r.method == M_GET || r.method == M_HEAD {
            let drc = hn_discard_body(r);
            if drc != 0 { return drc; }
            return arena_send_spec_headers(r);
        }
        let drc = hn_discard_body(r);
        if drc != 0 { return drc; }
        return arena_send_resp(r, 405, "text/plain", "Method Not Allowed");
    }
    if (r.method & (M_GET | M_POST | M_HEAD)) == 0 {
        let drc = hn_discard_body(r);
        if drc != 0 { return drc; }
        return arena_send_resp(r, 405, "text/plain", "Method Not Allowed");
    }
    if uri == "/baseline2" {
        let drc = hn_discard_body(r);
        if drc != 0 { return drc; }
        arena_num_buf.clear();
        format(arena_num_buf, arena_sum_args(rq_s(r, r.args)));
        return arena_send_resp(r, 200, "text/plain", arena_num_buf[..]);
    }
    if uri == "/baseline11" {
        if r.method == M_POST {
            if arena_try_inline_post(r) || h2_take_inline_body(r, arena_echo_buf) {
                let sum = arena_sum_args(rq_s(r, r.args)) + arena_parse_int(arena_echo_buf[..]);
                arena_num_buf.clear();
                format(arena_num_buf, sum);
                return arena_send_resp(r, 200, "text/plain", arena_num_buf[..]);
            }
            return arena_start_body(r);
        }
        let drc = hn_discard_body(r);
        if drc != 0 { return drc; }
        arena_num_buf.clear();
        format(arena_num_buf, arena_sum_args(rq_s(r, r.args)));
        return arena_send_resp(r, 200, "text/plain", arena_num_buf[..]);
    }
    if uri.len > 6 && uri[..6] == "/json/" {
        return arena_json_handler(r, uri);
    }
    if uri.len > 7 && uri[..7] == "/delay/" {
        let drc = hn_discard_body(r);
        if drc != 0 { return drc; }
        let ms = arena_parse_nonneg(uri[7..]);
        if ms < 0 {
            return arena_send_resp(r, 400, "text/plain", "Bad Request");
        }
        if ms > 0 && r.wake_kind == 0 {
            r.wake_ms = ms + 1;
            r.wake_kind = 2;
            return RC_AGAIN;
        }
        arena_num_buf.clear();
        format(arena_num_buf, ms);
        return arena_send_resp(r, 200, "text/plain", arena_num_buf[..]);
    }
    if uri == "/benchmark.BenchmarkService/GetSum" && r.method == M_POST {
        if h2_take_inline_body(r, arena_echo_buf) {
            return arena_handle_grpc_sum(r, arena_echo_buf[..]);
        }
        let wrc = h2_wait_inline_body(r);
        if wrc != 0 { return wrc; }
        return arena_start_body(r);
    }
    if uri == "/pipeline" {
        let drc = hn_discard_body(r);
        if drc != 0 { return drc; }
        return arena_send_resp(r, 200, "text/plain", "ok");
    }
    if uri == "/echo" && r.method == M_POST {
        if h2_take_inline_body(r, arena_echo_buf) {
            return arena_send_resp(r, 200, "application/octet-stream", arena_echo_buf[..]);
        }
        let wrc = h2_wait_inline_body(r);
        if wrc != 0 { return wrc; }
        return arena_start_body(r);
    }
    let drc = hn_discard_body(r);
    if drc != 0 { return drc; }
    return arena_send_resp(r, 404, "text/plain", "Not Found");
}
