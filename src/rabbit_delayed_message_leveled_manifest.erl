%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%

-module(rabbit_delayed_message_leveled_manifest).

%% Leveled saves its ledger manifest with term_to_binary, and the manifest
%% holds an array. Erlang/OTP 29 changed the array record, so leveled
%% crashes with badarg in array:get/2 when it loads a manifest written on
%% OTP 28 or older.

-include_lib("kernel/include/logger.hrl").

-export([upgrade/1]).

%% @doc Rewrites the ledger manifests under the Leveled root path that hold
%% an array in the format of Erlang/OTP 28 or older, when the running
%% release uses another format. Must be called before the bookie starts.
-spec upgrade(file:filename()) -> ok.
upgrade(RootPath) ->
    case is_new_array_format() of
        true ->
            %% Leveled loads only the newest manifest, but falls back to
            %% older ones if its checksum is wrong, so every retained
            %% manifest is converted.
            Pattern = filename:join([RootPath, "ledger", "ledger_manifest",
                                     "nonzero_*.man"]),
            lists:foreach(fun upgrade_file/1, filelib:wildcard(Pattern));
        false ->
            ok
    end.

%% array:upgrade/1 came with the new array format in OTP 29. Without it the
%% old format is the current one, so the manifests need not be read.
is_new_array_format() ->
    {module, array} = code:ensure_loaded(array),
    erlang:function_exported(array, upgrade, 1).

upgrade_file(File) ->
    case file:read_file(File) of
        {ok, <<CRC:32/integer, Bin/binary>>} ->
            case erlang:crc32(Bin) of
                CRC -> upgrade_manifest(File, binary_to_term(Bin));
                %% Leveled skips it as well
                _ -> ok
            end;
        _ ->
            ok
    end.

upgrade_manifest(File, Manifest) ->
    case element(2, Manifest) of
        %% The old array record. This code only runs where the current
        %% record is a different one.
        {array, _Size, _Max, _Default, _Elements} = Levels ->
            write_manifest(File, setelement(2, Manifest,
                                            upgrade_array(Levels))),
            ?LOG_INFO("Delayed message exchange: converted Leveled ledger "
                      "manifest ~ts written by an older Erlang/OTP release",
                      [File]);
        _ ->
            ok
    end.

%% array:upgrade/1 drops trailing default entries, so the size is restored.
%% Leveled does not put default values at the end of the array, so this is
%% just for extra safety. Without it the fixed array would shrink, and
%% Leveled would crash with badarg in array:get/2 or array:set/3 as soon as
%% it reads or updates a level past the new size.
%% array:resize/2 keeps a fixed array fixed.
upgrade_array({array, Size, _Max, _Default, _Elements} = Old) ->
    array:resize(Size, array:upgrade(Old)).

%% Written the way Leveled writes manifests. The .pnd name is the one Leveled
%% uses for a pending manifest, which it ignores on start.
write_manifest(File, Manifest) ->
    Bin = term_to_binary(Manifest),
    ok = leveled_util:safe_rename(filename:rootname(File) ++ ".pnd", File,
                                  <<(erlang:crc32(Bin)):32/integer,
                                    Bin/binary>>,
                                  true).
