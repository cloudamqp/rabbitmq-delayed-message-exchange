%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%

-module(leveled_manifest_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("common_test/include/ct.hrl").
-include_lib("eunit/include/eunit.hrl").

-define(KEYS, 2000).

all() ->
    [
     array_upgrade_comes_with_new_format,
     old_manifest_is_converted,
     current_manifest_is_left_alone,
     manifest_with_bad_checksum_is_left_alone
    ].

init_per_testcase(Testcase, Config) ->
    Path = filename:join(?config(priv_dir, Config), Testcase),
    [{root_path, Path} | Config].

end_per_testcase(_Testcase, Config) ->
    Config.

%% -------------------------------------------------------------------
%% Testcases.
%% -------------------------------------------------------------------

%% upgrade/1 skips the manifests when array:upgrade/1 is missing, and
%% otherwise takes every 5-tuple array for the old format. Both are only
%% right if that function exists exactly on the releases using the new
%% array format.
array_upgrade_comes_with_new_format(_Config) ->
    {module, array} = code:ensure_loaded(array),
    NewFormat = tuple_size(array:new()) =/= 5,
    ?assertEqual(NewFormat, erlang:function_exported(array, upgrade, 1)).

%% On OTP 29 and later, the bookie fails to start without the conversion.
old_manifest_is_converted(Config) ->
    Path = ?config(root_path, Config),
    ok = write_store(Path),
    Levels = [{F, element(2, read_manifest(F))} || F <- manifest_files(Path)],
    [ok = write_manifest(F, setelement(2, read_manifest(F), to_old_array(L)))
     || {F, L} <- Levels],

    ok = rabbit_delayed_message_leveled_manifest:upgrade(Path),

    [begin
         L1 = element(2, read_manifest(F)),
         ?assert(array:is_array(L1)),
         ?assertEqual(array:size(L), array:size(L1)),
         ?assertEqual(array:is_fix(L), array:is_fix(L1)),
         ?assertEqual(array:default(L), array:default(L1)),
         ?assertEqual(array:to_list(L), array:to_list(L1))
     end || {F, L} <- Levels],
    ok = check_store(Path).

current_manifest_is_left_alone(Config) ->
    Path = ?config(root_path, Config),
    ok = write_store(Path),
    Before = read_files(Path),

    ok = rabbit_delayed_message_leveled_manifest:upgrade(Path),

    ?assertEqual(Before, read_files(Path)),
    ok = check_store(Path).

manifest_with_bad_checksum_is_left_alone(Config) ->
    Path = ?config(root_path, Config),
    ok = write_store(Path),
    [F | _] = manifest_files(Path),
    Manifest = read_manifest(F),
    Bin = term_to_binary(setelement(2, Manifest,
                                    to_old_array(element(2, Manifest)))),
    BadCRC = erlang:crc32(Bin) bxor 1,
    ok = file:write_file(F, <<BadCRC:32/integer, Bin/binary>>),
    Before = read_files(Path),

    ok = rabbit_delayed_message_leveled_manifest:upgrade(Path),

    ?assertEqual(Before, read_files(Path)).

%% -------------------------------------------------------------------
%% Helpers.
%% -------------------------------------------------------------------

%% Small caches make Leveled write ledger files and manifests after a few
%% thousand keys.
bookie_opts(Path) ->
    [{root_path, Path},
     {compression_method, none},
     {log_level, warning},
     {cache_size, 100},
     {max_pencillercachesize, 400}].

write_store(Path) ->
    {ok, Bookie} = leveled_bookie:book_start(bookie_opts(Path)),
    [put_key(Bookie, I) || I <- lists:seq(1, ?KEYS)],
    %% The penciller's clerk writes the manifest in the background, and
    %% closing the bookie drops the work the clerk has not started yet.
    rabbit_ct_helpers:await_condition(
      fun() -> manifest_files(Path) =/= [] end, 30000),
    leveled_bookie:book_close(Bookie).

%% pause only asks the caller to slow down, the object is stored.
put_key(Bookie, I) ->
    case leveled_bookie:book_put(Bookie, <<"b">>, key(I), value(I), []) of
        ok -> ok;
        pause -> ok
    end.

check_store(Path) ->
    {ok, Bookie} = leveled_bookie:book_start(bookie_opts(Path)),
    [?assertEqual({ok, value(I)},
                  leveled_bookie:book_get(Bookie, <<"b">>, key(I)))
     || I <- lists:seq(1, ?KEYS)],
    leveled_bookie:book_close(Bookie).

key(I) -> <<I:64>>.

value(I) -> integer_to_binary(I).

manifest_files(Path) ->
    filelib:wildcard(filename:join([Path, "ledger", "ledger_manifest",
                                    "nonzero_*.man"])).

read_files(Path) ->
    [begin
         {ok, Bin} = file:read_file(F),
         {F, Bin}
     end || F <- manifest_files(Path)].

read_manifest(File) ->
    {ok, <<CRC:32/integer, Bin/binary>>} = file:read_file(File),
    CRC = erlang:crc32(Bin),
    binary_to_term(Bin).

write_manifest(File, Manifest) ->
    Bin = term_to_binary(Manifest),
    file:write_file(File, <<(erlang:crc32(Bin)):32/integer, Bin/binary>>).

%% The array as OTP 28 and older stores it. A fixed array of up to 10
%% entries is {array, Size, 0, Default, Leaf}, where Leaf is a 10-tuple.
to_old_array(A) ->
    Size = array:size(A),
    ?assert(array:is_fix(A) andalso Size =< 10),
    Default = array:default(A),
    Leaf = array:to_list(A) ++ lists:duplicate(10 - Size, Default),
    Old = {array, Size, 0, Default, list_to_tuple(Leaf)},
    case array:is_array(Old) of
        %% OTP 28 or older: this is the current format
        true -> ?assertEqual(A, Old);
        false -> ok
    end,
    Old.
