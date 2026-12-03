#!/usr/bin/env perl
# Wires the compiled-in HttpArena Goose handler module (src/http/harena.goose)
# into naati at Docker build time, matching how nginx compiles ngx_http_httparena_module.c.
use strict;
use warnings;

sub patch_file {
    my ($path, $fn) = @_;
    open my $in, '<', $path or die "open $path: $!";
    local $/;
    my $s = <$in>;
    close $in;
    $fn->(\$s);
    open my $out, '>', $path or die "write $path: $!";
    print {$out} $s;
    close $out;
}

patch_file('src/conf/schema_table.goose', sub {
    my ($s) = @_;
    $$s =~ s{(Directive \{ name: "empty_gif",[^\n]+\n)}{$1    Directive { name: "httparena", flags: 0x08000001, mtype: 4, module: "http_core_module", handler: "http_httparena" },\n}
        or die "schema_table.goose hook failed";
});

patch_file('src/conf/http_mods.goose', sub {
    my ($s) = @_;
    $$s =~ s{("stub_status",)}{$1 "httparena",}
        or die "http_mods.goose hook failed";
});

patch_file('src/conf/http_conf.goose', sub {
    my ($s) = @_;
    $$s =~ s{(let HH_SCGI = 10;\n)}{$1let HH_HTTPARENA = 11;\n}
        or die "http_conf.goose hook failed";
});

patch_file('src/conf/http_extra.goose', sub {
    my ($s) = @_;
    $$s =~ s{(if name == "stub_status" \{ L\.handler = HH_STUB_STATUS; return true; \}\n)}{$1    if name == "httparena" { L.handler = HH_HTTPARENA; return true; }\n}
        or die "http_extra.goose hook failed";
});

patch_file('src/conf/http_compile.goose', sub {
    my ($s) = @_;
    $$s =~ s{let dyn_handler = false;}{let dyn_handler = L.handler == HH_HTTPARENA;}
        or die "http_compile.goose fast_dyn hook failed";
});

patch_file('src/http/hmods.goose', sub {
    my ($s) = @_;
    $$s =~ s{(import http\.hmp4;\n)}{$1import http.harena;\n}
        or die "hmods.goose import failed";
    $$s =~ s{(if handler == HH_STUB_STATUS \{ return st_handler\(r\); \}\n)}{$1    if handler == HH_HTTPARENA { return arena_handler(r); }\n}
        or die "hmods.goose dispatch failed";
    $$s =~ s{(if handler == 0 \{ return false; \}\n    return false;)}{if handler == HH_HTTPARENA { return arena_fast_dyn(method, uri, args, req_body, out_status, out_ct, out_body); }\n    return false;}
        or die "hmods.goose fast_dyn dispatch failed";
});

patch_file('src/http/hstate.goose', sub {
    my ($s) = @_;
    $$s =~ s{(let CS_H2BODY = 23;[^\n]*\n)}{$1let CS_WS = 24;        // upgraded WebSocket echo connection (http/harena.goose)\n}
        or die "hstate.goose CS_WS failed";
});

patch_file('src/http/hout.goose', sub {
    my ($s) = @_;
    $$s =~ s{(let RC_H2BODY = -13;[^\n]*\n)}{$1let RC_WS = -14;       // connection upgraded to WebSocket (http/harena.goose)\n}
        or die "hout.goose RC_WS failed";
});

patch_file('src/http/hconn.goose', sub {
    my ($s) = @_;
    $$s =~ s{(import http\.hmods;\n)}{$1import http.harena;\n}
        or die "hconn.goose import failed";
    $$s =~ s{(if rc == RC_H2BODY \{\n        if c\.held > 0 \{ pf_flush_held\(c\); \}\n        c\.st = CS_H2BODY;\n        h2_body_wait_park\(idx, hc_locs\[r\.loc\]\.client_body_timeout\);\n        return;\n    \}\n)}{$1    if rc == RC_WS { arena_ws_enter(idx); return; }\n}g
        or die "hconn.goose RC_WS hook failed";
    $$s =~ s{(if st == CS_H2 \{ h2_timeout\(idx\); return; \}\n)}{$1    if st == CS_WS { hn_close(idx); return; }\n}
        or die "hconn.goose CS_WS timeout hook failed";
    $$s =~ s{(if st == CS_H2 \{ h2_event\(idx\); return; \}\n)}{$1        if st == CS_WS { arena_ws_event(idx); return; }\n}
        or die "hconn.goose CS_WS drive hook failed";
    $$s =~ s{(else if st == CS_H2 \{ h2_shutdown\(i\); \}\n)}{$1        else if st == CS_WS { hn_close(i); }\n}
        or die "hconn.goose CS_WS close_idle hook failed";
    $$s =~ s{(else if st == CS_WAIT \|\| st == CS_KEEPALIVE \|\| st == CS_READ \{ hn_close\(i\); \})}{else if st == CS_WAIT || st == CS_KEEPALIVE || st == CS_READ || st == CS_WS { hn_close(i); }}
        or die "hconn.goose CS_WS close_all hook failed";
});

patch_file('src/upstream/uengine.goose', sub {
    my ($s) = @_;
    $$s =~ s{(import http\.hdav;\n)}{$1import http.harena;\n}
        or die "uengine.goose import failed";
    $$s =~ s{(let UM_SCGI = 7;[^\n]*\n)}{$1let UM_ARENA = 8;\n}
        or die "uengine.goose UM_ARENA failed";
    $$s =~ s{(UM_DAV => hc_locs\[u\.loc\]\.px\.u,)}{$1 UM_ARENA => hc_locs[u.loc].px.u,}
        or die "uengine.goose cfg arm failed";
    $$s =~ s{(UM_DAV => false,)}{$1 UM_ARENA => false,}
        or die "uengine.goose unbuffered arm failed";
    $$s =~ s{(if k == UM_DAV \{ dav_put_finish\(idx, ui\); return true; \}\n)}{$1    if k == UM_ARENA { arena_post_finish(idx, ui); return true; }\n}
        or die "uengine.goose finish arm failed";
});

print "Wired httparena module into naati cleanly.\n";
