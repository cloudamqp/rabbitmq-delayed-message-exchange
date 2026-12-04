%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%%  Copyright (c) 2007-2020 VMware, Inc. or its affiliates.  All rights reserved.
%%

-module(rabbit_delayed_message_leveled).

-include_lib("rabbit_common/include/rabbit.hrl").
-include_lib("leveled/include/leveled.hrl").
-include("rabbit_delayed_message.hrl").

-define(APP, rabbitmq_delayed_message_exchange).

-define(BOOKIE(Bookie), persistent_term:put({?MODULE, bookie}, Bookie)).
-define(BOOKIE, persistent_term:get({?MODULE, bookie}, undefined)).

%% ordered_set ETS table keyed by <<TS:64/big, Random:16/binary>>.
%% Big-endian byte order means ets:first/1 always returns the minimum-timestamp key.
-define(INDEX_TABLE, rabbit_delayed_message_leveled_key_index).

-export([setup/0,
         destroy_db/0,
         compact_journal/0,
         messages_delayed/1,
         store_delay/3,
         get_first_delay/0,
         get_many/1,
         delete/1,
         delete_empty_key/1,
         list_all_keys/0,
         exchange_to_counter_bin/1,
         start_opts/1
        ]).

%% Internal exports for use by rabbit_delayed_message_m2k_converter
-export([start_db/0, internal_put/3]).

% --------------------------------------------
% Storage
% --------------------------------------------
-define(BUCKET, <<"x-delayed-messages">>).

%% Bookie options an operator may override. They are read from the
%% application environment under the name leveled gives them, and are
%% validated by the plugin's cuttlefish schema. Everything else
%% start_opts/1 passes is fixed: the reload strategy and the metadata
%% extractor are load-bearing for this store, and the root path is where
%% the plugin keeps its data.
-define(TUNABLE_BOOKIE_OPTS,
        [max_run_length,
         journalcompaction_scoreonein,
         max_journalobjectcount,
         max_journalsize,
         waste_retention_period,
         singlefile_compactionpercentage,
         maxrunlength_compactionpercentage]).

%% Leveled defaults to info, which logs a report on every journal roll,
%% compaction run and ledger merge. Warnings and errors are kept.
-define(DEFAULT_LOG_LEVEL, warning).

start_opts(Path) ->
    ExtractFun = fun(?DELAYED_MSG_TAG, _Size, delete) ->
                         {{0, 0, undefined}, []};
                    (?DELAYED_MSG_TAG, Size, {Exchange, _Msg}) ->
                         % We can get rid of the `erlang:phash2(ExNameBin)` in
                         % the first element of the tuple since leveled uses it
                         % during compaction to detect value changes. Since
                         % keys are unique and never overwritten the phash is
                         % not needed to detect changes.
                         {{0, Size, exchange_to_counter_bin(Exchange)}, []}
                 end,
    %% The fixed options come first so that no tunable can shadow them:
    %% leveled reads options with proplists:get_value/2, which returns
    %% the first match.
    [{root_path, Path},
     {compression_method, none},
     {reload_strategy, [{?DELAYED_MSG_TAG, recovr}]},
     {override_functions, [{extract_metadata, ExtractFun}]},
     {log_level, application:get_env(?APP, leveled_log_level, ?DEFAULT_LOG_LEVEL)}
     | tunable_bookie_opts()].

%% Options left unset are left out of the proplist entirely so that
%% leveled applies its own default.
tunable_bookie_opts() ->
    lists:filtermap(
      fun(Key) ->
              case application:get_env(?APP, Key) of
                  undefined   -> false;
                  {ok, Value} -> {true, {Key, Value}}
              end
      end, ?TUNABLE_BOOKIE_OPTS).

start_db() ->
    Path = db_path(),
    ok = filelib:ensure_path(Path),
    {ok, Bookie} = leveled_bookie:book_start(start_opts(Path)),
    ?BOOKIE(Bookie).

db_path() ->
    filename:join([rabbit_plugins:user_provided_plugins_data_dir(),
                   "rabbit_delayed_message",
                   "leveled"]).

setup() ->
    %% Close any bookie left open by the migration converter so there is at most
    %% one bookie at this path at a time. Errors are swallowed; the data is safe
    %% on disk via the leveled journal and will be recovered by book_start/1.
    try leveled_bookie:book_close(?BOOKIE) catch _:_ -> ok end,
    start_db(),
    init_index_and_counters().

%% Deletes the index and the Leveled store. If the bookie is not running
%% anymore (it is linked to the process which called start_db/0), its files
%% are deleted directly.
destroy_db() ->
    try ets:delete(?INDEX_TABLE) catch error:badarg -> ok end,
    try
        ok = leveled_bookie:book_destroy(?BOOKIE)
    catch
        _:_ -> _ = rabbit_file:recursive_delete([db_path()])
    end,
    _ = persistent_term:erase({?MODULE, bookie}),
    erase_counters().

%% Asks the bookie to compact the journal. Returns as soon as the job is
%% handed to leveled's inker: the compaction itself runs in leveled's own
%% clerk process. `busy' means the previous run has not finished yet.
-spec compact_journal() -> ok | busy | not_running | {error, term()}.
compact_journal() ->
    case ?BOOKIE of
        undefined ->
            not_running;
        Bookie ->
            try
                %% 300 passed to book_compactjournal/2 for API compatibility
                %% only: leveled discards it (see
                %% leveled_inker:ink_compactjournal/3).
                leveled_bookie:book_compactjournal(Bookie, 300)
            catch
                %% The bookie is gone or going away, which happens while
                %% rabbit_delayed_message restarts or the plugin is being
                %% disabled. Not an error: the next run picks it up.
                exit:{Reason, _} when Reason =:= noproc;
                                      Reason =:= normal;
                                      Reason =:= shutdown;
                                      Reason =:= killed ->
                    not_running;
                Class:Reason ->
                    {error, {Class, Reason}}
            end
    end.

messages_delayed(Exchange) ->
    case get_counter(exchange_to_counter_bin(Exchange)) of
        not_found -> 0;
        Count -> Count
    end.

store_delay(DelayTS, Exchange, Message) ->
    ExNameBin = exchange_to_counter_bin(Exchange),
    Key = make_key(DelayTS),
    ets:insert(?INDEX_TABLE, {{DelayTS, Key}, ExNameBin}),
    case internal_put(Key, Exchange, Message) of
        ok    -> ok;
        pause -> int_store_pause()
    end,
    increase_counter(ExNameBin).

internal_put(Key, Exchange, Message) ->
    leveled_bookie:book_put(?BOOKIE, ?BUCKET, Key,
                            {Exchange, Message},
                            [],
                            ?DELAYED_MSG_TAG).

get_first_delay() ->
    case ets:whereis(?INDEX_TABLE) of
        undefined ->
            undefined;
        _ ->
            case ets:first(?INDEX_TABLE) of
                '$end_of_table' ->
                    undefined;
                {DelayTS, _LeveledKey} = IndexKey ->
                    {DelayTS, IndexKey}
            end
    end.

get_many({_TS, LeveledKey} = _IndexKey) ->
    % We only return one entry per get_many call. This simplifies the
    % implementation around index ETS and Leveled Bookie. We just let the
    % gen_server trigger it's loop more times for leveled.
    case leveled_bookie:book_get(?BOOKIE, ?BUCKET, LeveledKey, ?DELAYED_MSG_TAG) of
        {ok, Msg} ->
            [Msg];
        _ ->
            []
    end;
get_many(_) ->
    %% Stale Mnesia-format key from a timer set before the migration to Leveled.
    %% The data is in Leveled under a different key; a new timer will be started
    %% by handle_info via maybe_delay_first/0 after this returns.
    [].

delete({_DelayTS, LeveledKey} = IndexKey) ->
    case ets:whereis(?INDEX_TABLE) of
        undefined ->
            ok;
        _ ->
            %% Using book_put/6 instead of book_delete/4 since the latter
            %% hardcodes ?STD_TAG
            leveled_bookie:book_put(?BOOKIE, ?BUCKET, LeveledKey, delete, [], ?DELAYED_MSG_TAG),
            case ets:take(?INDEX_TABLE, IndexKey) of
                [{_, ExNameBin}] -> decrease_counter(ExNameBin);
                [] -> ok
            end
    end.

delete_empty_key(IndexKey) ->
    ets:delete(?INDEX_TABLE, IndexKey).

make_key(DelayTS) ->
    <<DelayTS:64/big, (crypto:strong_rand_bytes(16))/binary>>.

exchange_to_counter_bin(#exchange{name = #resource{virtual_host = VHost, name = Name}}) ->
    VHostLen = byte_size(VHost),
    <<VHostLen:16/big, VHost/binary, Name/binary>>.

counter_bin_to_exchange_name(<<VHostLen:16/big, VHost:VHostLen/binary, Name/binary>>) ->
    #resource{virtual_host = VHost, kind = exchange, name = Name}.

% --------------------------------------------
% Counters
% --------------------------------------------

counter_key(ExNameBin) ->
    {?MODULE, counter, ExNameBin}.

%% Counters live in persistent_term, so they outlive the Leveled store and must
%% be erased together with it. Otherwise a re-enabled plugin would report the
%% counts of messages that were destroyed on disable.
erase_counters() ->
    _ = [persistent_term:erase(Key)
         || {{?MODULE, counter, _} = Key, _} <- persistent_term:get()],
    ok.

get_counter(ExNameBin) ->
    case persistent_term:get(counter_key(ExNameBin), undefined) of
        undefined -> not_found;
        Atomic ->
            atomics:get(Atomic, 1)
    end.

increase_counter(ExNameBin) ->
    Counter = persistent_term:get(counter_key(ExNameBin), undefined),
    case Counter of
        undefined ->
            Counter1 = atomics:new(1, [{signed, true}]),
            atomics:put(Counter1, 1, 1),
            persistent_term:put(counter_key(ExNameBin), Counter1);
        _ ->
            atomics:add(Counter, 1, 1)
    end.

decrease_counter(ExNameBin) ->
    case persistent_term:get(counter_key(ExNameBin), undefined) of
        undefined ->
            rabbit_log:warning("delayed message counter not found for exchange ~tp while trying to decrease", [counter_bin_to_exchange_name(ExNameBin)]);
        Counter ->
            case atomics:get(Counter, 1) of
                0 ->
                    rabbit_log:warning("delayed message counter already zero for exchange ~tp and we tried to decrease", [counter_bin_to_exchange_name(ExNameBin)]);
                _ ->
                    atomics:sub(Counter, 1, 1)
            end
    end.

% --------------------------------------------
% Internal functions
% --------------------------------------------

%% Creates the index table and initialises per-exchange counters in a single
%% Leveled metadata fold. The extract_metadata override stored ExNameBin in
%% the ledger head, so book_headfold can retrieve it without touching the journal.
init_index_and_counters() ->
    ok = erase_counters(),
    ets:new(?INDEX_TABLE, [named_table, ordered_set, public]),
    FoldFun = fun(_B, <<DelayTS:64/big, _:128>> = Key, ProxyBin, Acc) ->
        %% The ledger head is wrapped in a proxy_object by book_headfold.
        %% ExNameBin is in the UserMeta slot of the metadata tuple stored there.
        {proxy_object, {_Hash, _Size, ExNameBin}, _, _} = binary_to_term(ProxyBin),
        ets:insert(?INDEX_TABLE, {{DelayTS, Key}, ExNameBin}),
        maps:update_with(ExNameBin, fun(C) -> C + 1 end, 1, Acc)
    end,
    {async, Runner} = leveled_bookie:book_headfold(
        ?BOOKIE,
        ?DELAYED_MSG_TAG,
        {bucket_list, [?BUCKET]},
        {FoldFun, #{}},
        false,
        false,
        false),
    DelayedPerExchange = Runner(),
    maps:foreach(fun(ExNameBin, Count) ->
                      Atomic = atomics:new(1, [{signed, true}]),
                      atomics:put(Atomic, 1, Count),
                      persistent_term:put(counter_key(ExNameBin), Atomic)
              end, DelayedPerExchange).

list_all_keys() ->
    FoldFun = fun(_B, Key, Acc) -> [Key | Acc] end,
    {async, Runner} = leveled_bookie:book_keylist(
        ?BOOKIE, ?DELAYED_MSG_TAG, ?BUCKET, {FoldFun, []}),
    Runner().

%% Named for debugging: trace this function to observe backpressure events
%% during normal operation.
int_store_pause() ->
    rabbit_log:warning("Delayed message store pausing due to backpressure from Leveled Bookie", []),
    timer:sleep(1000).
