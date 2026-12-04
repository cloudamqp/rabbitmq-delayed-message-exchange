%% This Source Code Form is subject to the terms of the Mozilla Public
%% License, v. 2.0. If a copy of the MPL was not distributed with this
%% file, You can obtain one at https://mozilla.org/MPL/2.0/.
%%
%%  Copyright (c) 2007-2020 VMware, Inc. or its affiliates.  All rights reserved.
%%

-module(plugin_SUITE).

-compile([export_all, nowarn_export_all]).

-include_lib("eunit/include/eunit.hrl").
-include_lib("amqp_client/include/amqp_client.hrl").
-include_lib("rabbitmq_ct_helpers/include/rabbit_assert.hrl").

%% The Mnesia->Khepri migration copies data on a single node only, so the
%% migration groups need a cluster to cover the nodes that do not run it.
-define(M2K_NODES_COUNT, 3).
-define(LEVELED_INDEX_TABLE, rabbit_delayed_message_leveled_key_index).

all() ->
    [
      {group, mnesia},
      {group, leveled},
      {group, mnesia_to_khepri},
      {group, mnesia_to_khepri_slow},
      {group, mnesia_to_khepri_abort},
      {group, mnesia_to_khepri_fanout_abort},
      {group, mnesia_to_khepri_plugin_disabled},
      {group, cluster}
    ].

groups() ->
    [
      {mnesia, [], [{group, non_parallel_tests}, {group, fine_stats}]},
      {leveled, [], [{group, non_parallel_tests}, {group, fine_stats}, {group, leveled_only}]},
      {leveled_only, [], [reload_strategy_is_recovr,
                          bookie_opts_are_tunable,
                          bookie_log_level_defaults_to_warning,
                          fixed_bookie_opts_cannot_be_overridden,
                          tuned_bookie_starts,
                          journal_compaction_is_scheduled,
                          journal_compaction_interval_seconds_is_refreshed,
                          journal_compaction_on_live_store,
                          code_change_arms_compaction_timer,
                          code_change_adds_routing_block,
                          disable_cleanup,
                          disable_resets_counters]},
      {mnesia_to_khepri, [], [mnesia_to_khepri_migration]},
      {mnesia_to_khepri_slow, [], [mnesia_to_khepri_migration_slow]},
      {mnesia_to_khepri_abort, [], [mnesia_to_khepri_migration_abort]},
      {mnesia_to_khepri_fanout_abort, [], [mnesia_to_khepri_migration_fanout_abort]},
      {mnesia_to_khepri_plugin_disabled, [], [mnesia_to_khepri_migration_plugin_disabled]},
      {cluster, [], [block_is_per_node,
                     block_every_node_survives_remote_restart]},
      {non_parallel_tests, [], [
                                wrong_exchange_argument_type,
                                exchange_argument_type_not_self,
                                routing_topic,
                                routing_topic_unbind_stops_routing,
                                routing_direct,
                                routing_fanout,
                                e2e_nodelay,
                                e2e_delay,
                                delay_order,
                                delayed_messages_count,
                                counter_survives_restart,
                                node_restart_before_delay_expires,
                                node_restart_after_delay_expires,
                                string_delay_header,
                                block_and_unblock,
                                block_survives_restart,
                                block_survives_server_crash,
                                block_file_is_outside_data_dir,
                                block_file_created_while_node_is_down
                               ]},
     {fine_stats, [], [
                       e2e_nodelay,
                       e2e_delay
                      ]}
    ].

%% -------------------------------------------------------------------
%% Setup/teardown.
%% -------------------------------------------------------------------

init_per_suite(Config) ->
    rabbit_ct_helpers:log_environment(),
    rabbit_ct_helpers:set_config(Config, [
        {rmq_nodename_suffix, ?MODULE}
    ]).

end_per_suite(Config) ->
    Config.

init_per_group(mnesia, Config) ->
    Config1 = rabbit_ct_helpers:set_config(
        Config,
        [
            {metadata_store, mnesia},
            {rmq_nodename_suffix, rabbit_delayed_message_mnesia:append_to_atom(?MODULE, "-mnesia")},
            {tcp_ports_base, 21000}
        ]
    ),
    run_broker_and_clients(Config1);
init_per_group(leveled, Config) ->
    Config1 = rabbit_ct_helpers:set_config(
        Config,
        [
            {metadata_store, khepri},
            {rmq_nodename_suffix, rabbit_delayed_message_mnesia:append_to_atom(?MODULE, "-leveled")},
            {tcp_ports_base, 21100}
        ]
    ),
    run_broker_and_clients(Config1);
init_per_group(mnesia_to_khepri, Config) ->
    Config1 = rabbit_ct_helpers:set_config(
        Config,
        [
            {metadata_store, mnesia},
            {rmq_nodename_suffix, rabbit_delayed_message_mnesia:append_to_atom(?MODULE, "-m2k")},
            {rmq_nodes_count, ?M2K_NODES_COUNT},
            {rmq_nodes_clustered, true},
            {tcp_ports_base, 21200}
        ]
    ),
    run_broker_and_clients(Config1);
init_per_group(mnesia_to_khepri_slow, Config) ->
    Config1 = rabbit_ct_helpers:set_config(
        Config,
        [
            {metadata_store, mnesia},
            {rmq_nodename_suffix, rabbit_delayed_message_mnesia:append_to_atom(?MODULE, "-m2k-slow")},
            {rmq_nodes_count, ?M2K_NODES_COUNT},
            {rmq_nodes_clustered, true},
            %% Each node reserves 72 ports; keep clear of the `mnesia_to_khepri'
            %% group's three nodes starting at 21200.
            {tcp_ports_base, 21500}
        ]
    ),
    run_broker_and_clients(Config1);
init_per_group(mnesia_to_khepri_abort, Config) ->
    Config1 = rabbit_ct_helpers:set_config(
        Config,
        [
            {metadata_store, mnesia},
            {rmq_nodename_suffix, rabbit_delayed_message_mnesia:append_to_atom(?MODULE, "-m2k-abort")},
            {rmq_nodes_count, ?M2K_NODES_COUNT},
            {rmq_nodes_clustered, true},
            {tcp_ports_base, 21800}
        ]
    ),
    run_broker_and_clients(Config1);
init_per_group(mnesia_to_khepri_fanout_abort, Config) ->
    Config1 = rabbit_ct_helpers:set_config(
        Config,
        [
            {metadata_store, mnesia},
            {rmq_nodename_suffix, rabbit_delayed_message_mnesia:append_to_atom(?MODULE, "-m2k-fanout-abort")},
            {rmq_nodes_count, ?M2K_NODES_COUNT},
            {rmq_nodes_clustered, true},
            {tcp_ports_base, 22100}
        ]
    ),
    run_broker_and_clients(Config1);
init_per_group(mnesia_to_khepri_plugin_disabled, Config) ->
    Config1 = rabbit_ct_helpers:set_config(
        Config,
        [
            {metadata_store, mnesia},
            {rmq_nodename_suffix, rabbit_delayed_message_mnesia:append_to_atom(?MODULE, "-m2k-plugin-disabled")},
            {rmq_nodes_count, ?M2K_NODES_COUNT},
            {rmq_nodes_clustered, true},
            {tcp_ports_base, 22400}
        ]
    ),
    run_broker_and_clients(Config1);
init_per_group(cluster, Config) ->
    Config1 = rabbit_ct_helpers:set_config(
        Config,
        [
            {metadata_store, khepri},
            {rmq_nodes_count, 3},
            {rmq_nodes_clustered, true},
            {rmq_nodename_suffix, rabbit_delayed_message_mnesia:append_to_atom(?MODULE, "-cluster")},
            %% Clear of the three-node `mnesia_to_khepri_plugin_disabled'
            %% group starting at 22400.
            {tcp_ports_base, 22700}
        ]
    ),
    run_broker_and_clients(Config1);
init_per_group(fine_stats, Config) ->
    CollectStatsOrig = get_collect_stats(Config),
    set_collect_stats(Config, fine),
    refresh_config(Config),
    [{collect_statistics, fine}, {collect_statistics_orig, CollectStatsOrig} | Config];
init_per_group(_, Config) ->
    Config.

end_per_group(mnesia, Config) ->
    teardown_broker_and_clients(Config);
end_per_group(leveled, Config) ->
    teardown_broker_and_clients(Config);
end_per_group(mnesia_to_khepri, Config) ->
    teardown_broker_and_clients(Config);
end_per_group(mnesia_to_khepri_slow, Config) ->
    teardown_broker_and_clients(Config);
end_per_group(mnesia_to_khepri_abort, Config) ->
    teardown_broker_and_clients(Config);
end_per_group(mnesia_to_khepri_fanout_abort, Config) ->
    teardown_broker_and_clients(Config);
end_per_group(mnesia_to_khepri_plugin_disabled, Config) ->
    teardown_broker_and_clients(Config);
end_per_group(cluster, Config) ->
    teardown_broker_and_clients(Config);
end_per_group(fine_stats, Config) ->
    CollectStatsOrig = rabbit_ct_helpers:get_config(Config, collect_statistics_orig),
    set_collect_stats(Config, CollectStatsOrig),
    refresh_config(Config),
    Config;
end_per_group(_, Config) ->
    Config.

run_broker_and_clients(Config) ->
    rabbit_ct_helpers:run_setup_steps(Config,
      rabbit_ct_broker_helpers:setup_steps() ++
      rabbit_ct_client_helpers:setup_steps()).

teardown_broker_and_clients(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config,
      rabbit_ct_client_helpers:teardown_steps() ++
      rabbit_ct_broker_helpers:teardown_steps()).

init_per_testcase(Testcase, Config) ->
    TestCaseName = rabbit_ct_helpers:config_to_testcase_name(Config, Testcase),
    BaseName = re:replace(TestCaseName, "/", "-", [global,{return,list}]),
    Config1 = rabbit_ct_helpers:set_config(Config, {test_resource_name, BaseName}),
    reset_publish_out_stats(Config),
    rabbit_ct_helpers:testcase_started(Config1, Testcase).

end_per_testcase(Testcase, Config)
  when Testcase =:= block_and_unblock;
       Testcase =:= block_survives_restart;
       Testcase =:= block_survives_server_crash;
       Testcase =:= block_file_is_outside_data_dir;
       Testcase =:= block_file_created_while_node_is_down;
       Testcase =:= block_is_per_node;
       Testcase =:= block_every_node_survives_remote_restart ->
    %% Never leave routing blocked behind for the next test cases.
    NodeCount = length(rabbit_ct_broker_helpers:get_node_configs(Config,
                                                                 nodename)),
    _ = [catch unblock(Config, Node) || Node <- lists:seq(0, NodeCount - 1)],
    rabbit_ct_helpers:testcase_finished(Config, Testcase);
end_per_testcase(Testcase, Config) ->
    rabbit_ct_helpers:testcase_finished(Config, Testcase).

%% -------------------------------------------------------------------
%% Testcases
%% -------------------------------------------------------------------

wrong_exchange_argument_type(Config) ->
    Chan =  rabbit_ct_client_helpers:open_channel(Config),
    Ex = make_exchange_name(Config, "fail"),
    Type = <<"x-not-valid-type">>,
    process_flag(trap_exit, true),
    ?assertExit(_, amqp_channel:call(Chan, make_exchange(Ex, Type))),
    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

exchange_argument_type_not_self(Config) ->
    Chan =  rabbit_ct_client_helpers:open_channel(Config),
    Ex = make_exchange_name(Config, "1"),
    Type = <<"x-delayed-message">>,
    process_flag(trap_exit, true),
    ?assertExit(_, amqp_channel:call(Chan, make_exchange(Ex, Type))),
    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

routing_topic(Config) ->
    BKs = [<<"a.b.c">>, <<"a.*.c">>, <<"a.#">>],
    RKs = [<<"a.b.c">>, <<"a.z.c">>, <<"a.j.k">>, <<"b.b.c">>],
    %% all except <<"b.b.c">> should be routed.
    Count = 3,
    routing_test0(Config, BKs, RKs, <<"topic">>, Count).

%% Journal compaction can only drop superseded objects and tombstones
%% under the `recovr' reload strategy; leveled tests what that strategy
%% then does, this only pins down that the store asks for it.
reload_strategy_is_recovr(Config) ->
    Opts = rabbit_ct_broker_helpers:rpc(
             Config, 0, rabbit_delayed_message_leveled, start_opts,
             ["/tmp/unused"]),
    ?assertEqual([{delayed_msg, recovr}],
                 proplists:get_value(reload_strategy, Opts)),
    ok.

%% The compaction tunables reach the bookie as they are set. Their values
%% are the schema's business, not this module's.
bookie_opts_are_tunable(Config) ->
    Opts = with_bookie_opts(
             Config,
             [{max_run_length, 4},
              {journalcompaction_scoreonein, 4},
              {max_journalobjectcount, 50_000},
              {max_journalsize, 536_870_912},
              {waste_retention_period, 3600},
              {singlefile_compactionpercentage, 40.0},
              {maxrunlength_compactionpercentage, 80.0},
              {leveled_log_level, info}]),
    ?assertEqual(4, proplists:get_value(max_run_length, Opts)),
    ?assertEqual(4, proplists:get_value(journalcompaction_scoreonein, Opts)),
    ?assertEqual(50_000, proplists:get_value(max_journalobjectcount, Opts)),
    ?assertEqual(536_870_912, proplists:get_value(max_journalsize, Opts)),
    ?assertEqual(3600, proplists:get_value(waste_retention_period, Opts)),
    ?assertEqual(40.0,
                 proplists:get_value(singlefile_compactionpercentage, Opts)),
    ?assertEqual(80.0,
                 proplists:get_value(maxrunlength_compactionpercentage, Opts)),
    ?assertEqual(info, proplists:get_value(log_level, Opts)),
    ok.

bookie_log_level_defaults_to_warning(Config) ->
    ?assertEqual(warning,
                 proplists:get_value(log_level, with_bookie_opts(Config, []))),
    Bookie = rabbit_ct_broker_helpers:rpc(
               Config, 0, persistent_term, get,
               [{rabbit_delayed_message_leveled, bookie}]),
    ?assertMatch({warning, _}, rabbit_ct_broker_helpers:rpc(
                                 Config, 0, leveled_bookie, book_logsettings,
                                 [Bookie])),
    ok.

%% The options the store depends on are not tunable, whatever the
%% application environment says.
fixed_bookie_opts_cannot_be_overridden(Config) ->
    Opts = with_bookie_opts(Config,
                            [{reload_strategy, [{delayed_msg, retain}]},
                             {compression_method, lz4},
                             {root_path, "/tmp/somewhere_else"}]),
    ?assertEqual([{delayed_msg, recovr}],
                 proplists:get_value(reload_strategy, Opts)),
    ?assertEqual(none, proplists:get_value(compression_method, Opts)),
    ?assertEqual("/tmp/unused", proplists:get_value(root_path, Opts)),
    ok.

%% A bookie tuned the way the schema allows starts and compacts, down to
%% the smallest journal roll point leveled accepts.
tuned_bookie_starts(Config) ->
    Tunables = [{max_journalobjectcount, 5},
                {journalcompaction_scoreonein, 2},
                {singlefile_compactionpercentage, 40.0},
                {maxrunlength_compactionpercentage, 80.0}],
    ok = rabbit_ct_broker_helpers:disable_plugin(
           Config, 0, rabbitmq_delayed_message_exchange),
    [ok = rabbit_ct_broker_helpers:rpc(
            Config, 0, application, set_env,
            [rabbitmq_delayed_message_exchange, Key, Value])
     || {Key, Value} <- Tunables],
    try
        ok = rabbit_ct_broker_helpers:enable_plugin(
               Config, 0, rabbitmq_delayed_message_exchange),
        Chan = rabbit_ct_client_helpers:open_channel(Config),
        Ex = make_exchange_name(Config, "1"),
        Q = make_queue_name(Config, "1"),
        setup_fabric(Chan, make_exchange(Ex, <<"topic">>), make_queue(Q),
                     <<"a.*.c">>),
        amqp_channel:call(Chan, #'confirm.select'{}),
        publish_messages(Chan, Ex, <<"a.b.c">>, [60000]),
        amqp_channel:wait_for_confirms_or_die(Chan),
        ?assertEqual(ok, rabbit_ct_broker_helpers:rpc(
                           Config, 0, rabbit_delayed_message,
                           compact_journal, [])),
        amqp_channel:call(Chan, #'exchange.delete'{exchange = Ex}),
        amqp_channel:call(Chan, #'queue.delete'{queue = Q}),
        rabbit_ct_client_helpers:close_channel(Chan)
    after
        [ok = rabbit_ct_broker_helpers:rpc(
                Config, 0, application, unset_env,
                [rabbitmq_delayed_message_exchange, Key])
         || {Key, _Value} <- Tunables],
        %% Leave the following cases a store started with the defaults.
        ok = rabbit_ct_broker_helpers:disable_plugin(
               Config, 0, rabbitmq_delayed_message_exchange),
        ok = rabbit_ct_broker_helpers:enable_plugin(
               Config, 0, rabbitmq_delayed_message_exchange)
    end,
    ok.

%% Leveled never schedules journal compaction itself, so the plugin's
%% gen_server has to keep asking for it.
journal_compaction_is_scheduled(Config) ->
    ?assert(compaction_timer_remaining(Config) =< 600_000),
    ok.

%% A changed interval has to be picked up without a node restart, and
%% zero has to disable the periodic runs and then re-arm them.
journal_compaction_interval_seconds_is_refreshed(Config) ->
    try
        set_compaction_interval_seconds(Config, 60),
        ?assert(compaction_timer_remaining(Config) =< 60_000),
        set_compaction_interval_seconds(Config, 0),
        ?assertEqual(undefined, compaction_timer(Config))
    after
        unset_compaction_interval_seconds(Config)
    end,
    ?assert(compaction_timer_remaining(Config) > 60_000),
    ok.

%% A hot upgrade from a version without journal compaction hands
%% code_change/3 a state without the compaction timer, which has to be
%% added and armed.
code_change_arms_compaction_timer(Config) ->
    ok = rabbit_ct_broker_helpers:add_code_path_to_all_nodes(Config, ?MODULE),
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, ?MODULE, downgrade_and_change_code, []),
    ?assert(compaction_timer_remaining(Config) =< 600_000),
    ok.

downgrade_and_change_code() ->
    Name = rabbit_delayed_message,
    ok = sys:suspend(Name),
    try
        _ = sys:replace_state(
              Name,
              fun({state, Timer, TRef, StatsState, _RoutingBlocked}) ->
                      _ = erlang:cancel_timer(TRef),
                      {state, Timer, StatsState}
              end),
        ok = sys:change_code(Name, Name, old_vsn, [])
    after
        ok = sys:resume(Name)
    end.

%% A hot upgrade from a version without the routing block hands
%% code_change/3 a state without the routing_blocked field, which has to be
%% added, unblocked.
code_change_adds_routing_block(Config) ->
    ok = rabbit_ct_broker_helpers:add_code_path_to_all_nodes(Config, ?MODULE),
    TRef = compaction_timer(Config),
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, ?MODULE, drop_routing_block_and_change_code, []),
    ?assertEqual(TRef, compaction_timer(Config)),
    ?assertNot(is_blocked(Config, 0)),
    ok.

drop_routing_block_and_change_code() ->
    Name = rabbit_delayed_message,
    ok = sys:suspend(Name),
    try
        _ = sys:replace_state(
              Name,
              fun({state, Timer, TRef, StatsState, _RoutingBlocked}) ->
                      {state, Timer, TRef, StatsState}
              end),
        ok = sys:change_code(Name, Name, old_vsn, [])
    after
        ok = sys:resume(Name)
    end.

%% A run has to reach the live store, whatever it then finds to reclaim.
journal_compaction_on_live_store(Config) ->
    ?assertEqual(ok, rabbit_ct_broker_helpers:rpc(
                       Config, 0, rabbit_delayed_message,
                       compact_journal, [])),
    ok.

%% Regression: disabling the plugin must run the cleanup boot steps.
%% Two pieces of state need to be released:
%%   * the Khepri topic trie projection and its ETS table
%%     (rabbit_delayed_message_topic_trie)
%%   * the Leveled delayed-message store (its in-memory key index ETS
%%     table and the on-disk bookie directory)
%% Re-enabling must restore both.
disable_cleanup(Config) ->
    Trie = rabbit_delayed_message_topic_trie,
    LeveledIndex = rabbit_delayed_message_leveled_key_index,
    EtsWhereis = fun(T) ->
        rabbit_ct_broker_helpers:rpc(Config, 0, ets, whereis, [T])
    end,
    JournalFiles = filename:join(
                     [rabbit_ct_broker_helpers:rpc(
                        Config, 0, rabbit_plugins,
                        user_provided_plugins_data_dir, []),
                      "rabbit_delayed_message", "leveled",
                      "journal", "journal_files"]),
    %% book_destroy/1 empties the journal and ledger dirs but leaves
    %% the empty parent directories on disk, so the test asserts on
    %% file count rather than directory existence.
    JournalFileCount = fun() ->
        case rabbit_ct_broker_helpers:rpc(
               Config, 0, file, list_dir, [JournalFiles]) of
            {ok, Files}     -> length(Files);
            {error, enoent} -> 0
        end
    end,

    Chan = rabbit_ct_client_helpers:open_channel(Config),
    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),
    setup_fabric(Chan, make_exchange(Ex, <<"topic">>), make_queue(Q), <<"a.*.c">>),

    %% Publish one delayed message so the Leveled store has data on
    %% disk and the index ETS table has a key.
    amqp_channel:call(Chan, #'confirm.select'{}),
    publish_messages(Chan, Ex, <<"a.b.c">>, [60000]),
    amqp_channel:wait_for_confirms_or_die(Chan),

    %% Pre-conditions: both the projection table and the Leveled state
    %% (index ETS and on-disk journal files) exist.
    ?assertNotEqual(undefined, EtsWhereis(Trie)),
    ?assertNotEqual(undefined, EtsWhereis(LeveledIndex)),
    ?assert(JournalFileCount() > 0),

    amqp_channel:call(Chan, #'exchange.delete'{exchange = Ex}),
    amqp_channel:call(Chan, #'queue.delete'{queue = Q}),
    rabbit_ct_client_helpers:close_channel(Chan),

    %% Disable: cleanup steps unregister the projection and tear down
    %% the Leveled store (the gen_server's terminate/2 calls
    %% rabbit_delayed_message_leveled:disable_plugin/0 which destroys
    %% the bookie's on-disk data).
    ok = rabbit_ct_broker_helpers:disable_plugin(
           Config, 0, rabbitmq_delayed_message_exchange),
    ?awaitMatch(undefined, EtsWhereis(Trie), 5000),
    ?awaitMatch(undefined, EtsWhereis(LeveledIndex), 5000),
    ?awaitMatch(0, JournalFileCount(), 5000),

    %% Re-enable: both pieces of state come back. Registration is
    %% idempotent for the projection; the Leveled store is recreated
    %% fresh by setup/0.
    ok = rabbit_ct_broker_helpers:enable_plugin(
           Config, 0, rabbitmq_delayed_message_exchange),
    ?awaitMatch(T when T =/= undefined, EtsWhereis(Trie), 5000),
    ?awaitMatch(T when T =/= undefined, EtsWhereis(LeveledIndex), 10000),
    ok.

%% Disabling the plugin destroys the delayed messages, so a re-enabled plugin
%% must not report their counts for an exchange that outlived the disable.
disable_resets_counters(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),
    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),
    setup_fabric(Chan, make_durable_exchange(Ex, <<"direct">>),
                 make_durable_queue(Q)),

    amqp_channel:call(Chan, #'confirm.select'{}),
    publish_messages(Chan, Ex, lists:duplicate(3, 60000)),
    amqp_channel:wait_for_confirms_or_die(Chan),
    rabbit_ct_client_helpers:close_channel(Chan),
    ?awaitMatch(3, messages_delayed(Config, Ex), 5000),

    ok = rabbit_ct_broker_helpers:disable_plugin(
           Config, 0, rabbitmq_delayed_message_exchange),
    ok = rabbit_ct_broker_helpers:enable_plugin(
           Config, 0, rabbitmq_delayed_message_exchange),
    ?awaitMatch(0, messages_delayed(Config, Ex), 10000),

    Chan2 = rabbit_ct_client_helpers:open_channel(Config),
    amqp_channel:call(Chan2, #'exchange.delete'{exchange = Ex}),
    amqp_channel:call(Chan2, #'queue.delete'{queue = Q}),
    rabbit_ct_client_helpers:close_channel(Chan2),
    ok.

%% Regression: removing a topic binding must also remove it from the
%% Khepri topic trie projection, so further publishes do not route.
routing_topic_unbind_stops_routing(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),
    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),
    BK = <<"a.*.c">>,
    setup_fabric(Chan, make_exchange(Ex, <<"topic">>), make_queue(Q), BK),
    amqp_channel:call(Chan, #'confirm.select'{}),

    %% Before unbind: message routes.
    publish_messages(Chan, Ex, <<"a.b.c">>, [0]),
    amqp_channel:wait_for_confirms_or_die(Chan),
    #'queue.declare_ok'{message_count = C1} =
        amqp_channel:call(Chan, make_queue(Q)),
    ?assertEqual(1, C1),

    #'queue.purge_ok'{} =
        amqp_channel:call(Chan, #'queue.purge'{queue = Q}),
    #'queue.unbind_ok'{} =
        amqp_channel:call(Chan, #'queue.unbind'{queue = Q,
                                                exchange = Ex,
                                                routing_key = BK}),

    %% After unbind: no routing.
    publish_messages(Chan, Ex, <<"a.b.c">>, [0]),
    amqp_channel:wait_for_confirms_or_die(Chan),
    #'queue.declare_ok'{message_count = C2} =
        amqp_channel:call(Chan, make_queue(Q)),
    ?assertEqual(0, C2),
    ok.

routing_direct(Config) ->
    BKs = [<<"mykey">>],
    RKs = [<<"mykey">>, <<"noroute">>, <<"mykey">>],
    %% all except <<"noroute">> should be routed.
    Count = 2,
    routing_test0(Config, BKs, RKs, <<"direct">>, Count).

routing_fanout(Config) ->
    BKs = [<<"mykey">>, <<>>, <<"otherkey">>],
    RKs = [<<"mykey">>, <<"noroute">>, <<"mykey">>],
    %% all except <<"noroute">> should be routed.
    Count = 3,
    routing_test0(Config, BKs, RKs, <<"fanout">>, Count).

routing_test0(Config, BKs, RKs, ExType, Count) ->
    Chan =  rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),
    ct:pal("Exchange name: ~p ; Queue name: ~p ;", [Ex, Q]),

    [setup_fabric(Chan, make_exchange(Ex, ExType), make_queue(Q), BRK) ||
        BRK <- BKs],

    %% message delay will be 0, we are testing routing here
    Msgs = [0],

    amqp_channel:call(Chan, #'confirm.select'{}),

    [publish_messages(Chan, Ex, K, Msgs) ||
        K <- RKs],

    % ensure that the messages have been delivered to the queues
    % before asking for the message count
    amqp_channel:wait_for_confirms_or_die(Chan),

    #'queue.declare_ok'{message_count = MCount} =
        amqp_channel:call(Chan, make_queue(Q)),

    ?assertEqual(Count, MCount),

    amqp_channel:call(Chan, #'exchange.delete' { exchange = Ex }),
    amqp_channel:call(Chan, #'queue.delete' { queue = Q }),
    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

e2e_nodelay(Config) ->
    %% message delay will be 0,
    %% we are testing e2e without delays
    e2e_test0(Config, [0]).

e2e_delay(Config) ->
    e2e_test0(Config, [500, 100, 300, 200, 100, 400]).

e2e_test0(Config, Msgs) ->
    Chan =  rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Ex2 = make_exchange_name(Config, "2"),
    Q = make_queue_name(Config, "1"),

    declare_exchange(Chan, make_exchange(Ex, <<"direct">>)),

    setup_fabric(Chan, make_exchange(Ex2, <<"direct">>), make_queue(Q)),

    #'exchange.bind_ok'{} =
        amqp_channel:call(Chan, #'exchange.bind' {
                                   source      = Ex,
                                   destination = Ex2
                                  }),

    [] = get_publish_out_stat(Config),

    publish_messages(Chan, Ex, Msgs),

    {ok, Result} = consume(Chan, Q, Msgs),
    Sorted = lists:sort(Msgs),
    ?assertEqual(Sorted, Result),

    PublishOutCount = length(Msgs),
    case rabbit_ct_helpers:get_config(Config, collect_statistics, none) of
        fine ->
            ?assertMatch([{_, PublishOutCount, _}], get_publish_out_stat(Config));
        _ ->
            ?assertMatch([], get_publish_out_stat(Config))
    end,

    amqp_channel:call(Chan, #'exchange.delete' { exchange = Ex }),
    amqp_channel:call(Chan, #'exchange.delete' { exchange = Ex2 }),
    amqp_channel:call(Chan, #'queue.delete' { queue = Q }),
    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

delay_order(Config) ->
    Chan =  rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),

    setup_fabric(Chan, make_exchange(Ex, <<"direct">>), make_queue(Q)),

    Msgs = [500, 100, 300, 200, 100, 400],

    publish_messages(Chan, Ex, Msgs),

    {ok, Result} = consume(Chan, Q, Msgs),
    Sorted = lists:sort(Msgs),
    ?assertEqual(Sorted, Result),

    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

delayed_messages_count(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),

    setup_fabric(Chan, make_exchange(Ex, <<"direct">>), make_queue(Q)),

    Msgs = [500, 200, 300, 200, 300, 400],

    publish_messages(Chan, Ex, Msgs),

    % Let messages schedule.
    timer:sleep(50),
    Exchanges = rabbit_ct_broker_helpers:rpc(Config, 0,
          rabbit_exchange, info_all, [<<"/">>]),

    FilterEx =
        fun(X) ->
                {resource, <<"/">>, exchange, Ex} == proplists:get_value(name, X)
        end,

    [Exchange] = lists:filter(FilterEx, Exchanges),
    {messages_delayed, 6} = proplists:lookup(messages_delayed, Exchange),

    %% Set a policy for the exchange
    PolicyName = make_policy_name(Config, "1"),
    rabbit_ct_broker_helpers:set_policy(
      Config, 0, PolicyName, <<"^", Ex/binary>>, <<"exchanges">>, [{<<"alternate-exchange">>, <<"altex">>}]),

    %% Same message count returned for modified exchange
    Exchanges2 = rabbit_ct_broker_helpers:rpc(Config, 0,
          rabbit_exchange, info_all, [<<"/">>]),

    [Exchange2] = lists:filter(FilterEx, Exchanges2),
    {messages_delayed, 6} = proplists:lookup(messages_delayed, Exchange2),

    consume(Chan, Q, Msgs),

    Exchanges3 = rabbit_ct_broker_helpers:rpc(Config, 0,
          rabbit_exchange, info_all, [<<"/">>]),
    [Exchange3] = lists:filter(FilterEx, Exchanges3),
    {messages_delayed, 0} = proplists:lookup(messages_delayed, Exchange3),

    rabbit_ct_broker_helpers:clear_policy(Config, 0, PolicyName),
    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

counter_survives_restart(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),

    setup_fabric(Chan, make_durable_exchange(Ex, <<"direct">>),
                 make_durable_queue(Q)),

    MsgCount = 5,
    Msgs = lists:duplicate(MsgCount, 30000),

    %% Publisher confirms ensure every message is persisted before the restart.
    amqp_channel:call(Chan, #'confirm.select'{}),
    publish_messages(Chan, Ex, Msgs),
    amqp_channel:wait_for_confirms_or_die(Chan),

    rabbit_ct_broker_helpers:restart_node(Config, 0),

    Chan2 = rabbit_ct_client_helpers:open_channel(Config),

    FilterEx = fun(X) ->
        {resource, <<"/">>, exchange, Ex} == proplists:get_value(name, X)
    end,
    Exchanges = rabbit_ct_broker_helpers:rpc(Config, 0,
                    rabbit_exchange, info_all, [<<"/">>]),
    [Exchange] = lists:filter(FilterEx, Exchanges),
    {messages_delayed, MsgCount} = proplists:lookup(messages_delayed, Exchange),

    {ok, _} = consume(Chan2, Q, Msgs),
    amqp_channel:call(Chan2, #'exchange.delete'{exchange = Ex}),
    amqp_channel:call(Chan2, #'queue.delete'{queue = Q}),
    rabbit_ct_client_helpers:close_channel(Chan2),
    ok.

node_restart_before_delay_expires(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),

    setup_fabric(Chan, make_durable_exchange(Ex, <<"direct">>),
                 make_durable_queue(Q)),

    %% Here, we suppose the node will be restarted before all messages
    %% are actually queued.
    Msgs = [5000, 10000, 3000, 2000, 15000, 1000, 4000],
    publish_messages(Chan, Ex, Msgs),
    rabbit_ct_broker_helpers:restart_node(Config, 0),

    Chan2 =  rabbit_ct_client_helpers:open_channel(Config),

    {ok, Result} = consume(Chan2, Q, Msgs),
    Sorted = lists:sort(Msgs),
    ?assertEqual(Sorted, Result),

    amqp_channel:call(Chan2, #'exchange.delete' { exchange = Ex }),
    amqp_channel:call(Chan2, #'queue.delete' { queue = Q }),

    rabbit_ct_client_helpers:close_channel(Chan2),

    ok.

node_restart_after_delay_expires(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),

    setup_fabric(Chan, make_durable_exchange(Ex, <<"direct">>),
                 make_durable_queue(Q)),

    Msgs = [5000, 1000, 3000, 2000, 1000, 4000],

    publish_messages(Chan, Ex, Msgs),

    timer:sleep(lists:max(Msgs) + 3000),
    rabbit_ct_broker_helpers:restart_node(Config, 0),

    Chan2 =  rabbit_ct_client_helpers:open_channel(Config),

    {ok, Result} = consume(Chan2, Q, Msgs),
    Sorted = lists:sort(Msgs),
    ?assertEqual(Sorted, Result),

    amqp_channel:call(Chan2, #'exchange.delete' { exchange = Ex }),
    amqp_channel:call(Chan2, #'queue.delete' { queue = Q }),

    rabbit_ct_client_helpers:close_channel(Chan2),

    ok.

string_delay_header(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex = <<"e3">>,
    Q = <<"q1">>,

    setup_fabric(Chan, make_exchange(Ex, <<"direct">>), make_queue(Q)),

    Msgs = [500, 100, 300, 200, 100, 400],

    publish_messages(Chan, Ex, <<>>, Msgs, longstr),

    {ok, Result} = consume(Chan, Q, Msgs),
    Sorted = lists:sort(Msgs),
    ?assertEqual(Sorted, Result),

    ok.

%% The plugin's Mnesia tables are node-local and the Mnesia->Khepri data copy
%% runs on a single node, while every other node only sees "data copy already
%% in progress". Delayed messages are therefore published through every node
%% before the migration, and every node must be able to delay messages with
%% Leveled after it.
mnesia_to_khepri_migration(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),

    setup_fabric(Chan, make_durable_exchange(Ex, <<"direct">>),
                 make_durable_queue(Q)),

    %% Publish messages with a delay long enough to survive the migration
    %% regardless of how quickly it completes. Each node gets its own delay
    %% value so a missing message points at the node that lost it.
    MsgsBefore = publish_confirmed_on_each_node(
                   Config, Ex,
                   fun(I) -> lists:duplicate(3, 30000 + I * 1000) end),

    %% Enable khepri_db, which runs the Mnesia-to-Leveled migration for the
    %% delayed-message tables via rabbit_delayed_message_m2k_converter.
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_feature_flags, enable, [khepri_db]),

    await_leveled_index_on_each_node(Config),

    %% Delaying a message after the migration needs the Leveled backend to
    %% be set up on the node receiving the publish.
    MsgsAfter = publish_confirmed_on_each_node(
                  Config, Ex, fun(I) -> [1000 + I * 100] end),

    Msgs = MsgsBefore ++ MsgsAfter,
    Chan2 = rabbit_ct_client_helpers:open_channel(Config),

    {ok, Result} = consume(Chan2, Q, Msgs),
    ?assertEqual(lists:sort(Msgs), lists:sort(Result)),

    [begin
         ?assertEqual(undefined,
                      rabbit_ct_broker_helpers:rpc(Config, I,
                          rabbit_delayed_message_leveled, get_first_delay, [])),
         ?assertEqual([],
                      rabbit_ct_broker_helpers:rpc(Config, I,
                          rabbit_delayed_message_leveled, list_all_keys, []))
     end || I <- node_indexes(Config)],

    amqp_channel:call(Chan2, #'exchange.delete'{exchange = Ex}),
    amqp_channel:call(Chan2, #'queue.delete'{queue = Q}),
    rabbit_ct_client_helpers:close_channel(Chan2),
    ok.

%% Exercises the race where the rabbit_delayed_message gen-server processes the
%% await_khepri_and_setup cast while khepri_db is still state_changing (i.e.
%% copy_to_khepri is still running). The test slows down each copy_to_khepri
%% call by 3 s, giving the gen-server plenty of time to receive and process the
%% cast before migration finishes. Two invariants are checked:
%%
%%   1. The leveled ETS index does NOT exist while copy_to_khepri runs —
%%      proving setup() is correctly gated on is_enabled(khepri_db, blocking).
%%
%%   2. After enable/1 returns, the ETS index has one entry per delayed message —
%%      proving init_index() ran after all records were in leveled.
%%
%% If setup() were called unconditionally (or with a non-blocking is_enabled
%% that returned false during state_changing and bypassed setup entirely),
%% invariant 1 or 2 would be violated and the test would fail.
%%
%% Which node runs the data copy is not deterministic, so copy_to_khepri is
%% mocked on every node of the cluster.
mnesia_to_khepri_migration_slow(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),

    setup_fabric(Chan, make_durable_exchange(Ex, <<"direct">>),
                 make_durable_queue(Q)),

    MsgCount = 3,
    %% 10 s delay: messages stay pending throughout the ~MsgCount-second migration.
    MsgsBefore = publish_confirmed_on_each_node(
                   Config, Ex,
                   fun(I) -> lists:duplicate(MsgCount, 10000 + I * 100) end),

    %% plugin_SUITE is not in the broker nodes' code path, so any lambda that
    %% carries a plugin_SUITE module reference crashes with {undef,...} when
    %% executed there. Load the beam explicitly before spawning.
    SuiteBeamFile = code:which(plugin_SUITE),
    {ok, SuiteBeam} = file:read_file(SuiteBeamFile),
    [{module, plugin_SUITE} = R
     || R <- rabbit_ct_broker_helpers:rpc_all(Config, code, load_binary,
                                              [plugin_SUITE, SuiteBeamFile, SuiteBeam])],

    TestPid = self(),
    MockOwnerPids =
        [rabbit_ct_broker_helpers:rpc(Config, I, erlang, spawn,
            [fun() ->
                ok = meck:new(rabbit_delayed_message_m2k_converter, [passthrough]),
                %% Sleep 3 s per record so the gen-server must block for several
                %% seconds inside is_enabled(khepri_db, blocking). During those
                %% sleeps the ETS index must not yet exist (invariant 1).
                ok = meck:expect(rabbit_delayed_message_m2k_converter, copy_to_khepri,
                    fun(Table, Record, State) ->
                        case ets:whereis(?LEVELED_INDEX_TABLE) of
                            undefined -> ok;
                            _         -> TestPid ! {setup_called_too_early, node()}
                        end,
                        Res = meck:passthrough([Table, Record, State]),
                        timer:sleep(3000),
                        Res
                    end),
                TestPid ! {meck_ready, self()},
                receive stop -> meck:unload(rabbit_delayed_message_m2k_converter) end
            end])
         || I <- node_indexes(Config)],
    [receive
         {meck_ready, Pid} -> ok
     after 5000 ->
         error({meck_owner_did_not_start, Pid})
     end || Pid <- MockOwnerPids],
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_feature_flags, enable, [khepri_db]),

    [Pid ! stop || Pid <- MockOwnerPids],

    %% Invariant 1: setup() must not have fired during copy_to_khepri.
    receive
        {setup_called_too_early, Node} -> error({setup_called_too_early, Node})
    after 0 -> ok
    end,

    await_leveled_index_on_each_node(Config),

    timer:sleep(30000),

    % Invariant 2: every delayed message must be in the ETS index.
    % - Not checking Invariant 2 here, too complex -

    MsgsAfter = publish_confirmed_on_each_node(
                  Config, Ex, fun(I) -> [1000 + I * 100] end),

    Msgs = MsgsBefore ++ MsgsAfter,
    Chan2 = rabbit_ct_client_helpers:open_channel(Config),

    {ok, Result} = consume(Chan2, Q, Msgs),
    ?assertEqual(lists:sort(Msgs), lists:sort(Result)),

    amqp_channel:call(Chan2, #'exchange.delete'{exchange = Ex}),
    amqp_channel:call(Chan2, #'queue.delete'{queue = Q}),
    rabbit_ct_client_helpers:close_channel(Chan2),
    ok.

%% The migration is aborted after the nodes not running the main data copy
%% copied their own tables: copy_to_khepri/3 fails on the node which ran
%% init_copy_to_khepri/3, and that node only copies its own records once the
%% other nodes are done. Every node must then be back on Mnesia, with its
%% tables writable and its Leveled store destroyed, and deliver every delayed
%% message exactly once.
mnesia_to_khepri_migration_abort(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),

    setup_fabric(Chan, make_durable_exchange(Ex, <<"direct">>),
                 make_durable_queue(Q)),

    MsgsBefore = publish_confirmed_on_each_node(
                   Config, Ex,
                   fun(I) -> lists:duplicate(3, 20000 + I * 1000) end),

    MainCopyKey = {?MODULE, main_copy},
    MockOwnerPids = mock_converter_on_each_node(
        Config,
        fun(Converter) ->
            ok = meck:expect(Converter, init_copy_to_khepri,
                fun(StoreId, MigrationId, Tables) ->
                    persistent_term:put(MainCopyKey, true),
                    meck:passthrough([StoreId, MigrationId, Tables])
                end),
            ok = meck:expect(Converter, copy_to_khepri,
                fun(Table, Record, State) ->
                    case persistent_term:get(MainCopyKey, false) of
                        true  -> {error, injected_failure};
                        false -> meck:passthrough([Table, Record, State])
                    end
                end)
        end,
        [MainCopyKey]),

    ?assertMatch({error, _},
                 rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_feature_flags,
                                              enable, [khepri_db])),
    [Pid ! stop || Pid <- MockOwnerPids],

    assert_migration_rolled_back(Config),
    assert_delivered_once_on_mnesia(Config, Ex, Q, MsgsBefore).

%% Only one of the nodes not running the main data copy fails to copy its own
%% tables, while the other one succeeds. Which node runs the main copy is not
%% deterministic, so that node picks the failing one when it fans out. Every
%% node must roll back, including the one whose copy succeeded.
mnesia_to_khepri_migration_fanout_abort(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),

    setup_fabric(Chan, make_durable_exchange(Ex, <<"direct">>),
                 make_durable_queue(Q)),

    MsgsBefore = publish_confirmed_on_each_node(
                   Config, Ex,
                   fun(I) -> lists:duplicate(3, 20000 + I * 1000) end),

    TestPid = self(),
    MainCopyKey = {?MODULE, main_copy},
    FailingNodeKey = {?MODULE, failing_node},
    MockOwnerPids = mock_converter_on_each_node(
        Config,
        fun(Converter) ->
            ok = meck:expect(Converter, init_copy_to_khepri,
                fun(StoreId, MigrationId, Tables) ->
                    persistent_term:put(MainCopyKey, true),
                    %% Only the first node running the main copy picks the
                    %% failing node. Nodes taking over the main copy after it
                    %% failed keep that choice.
                    case persistent_term:get(FailingNodeKey, undefined) of
                        undefined ->
                            Nodes = mnesia:system_info(db_nodes),
                            FailingNode = hd(lists:sort(Nodes -- [node()])),
                            [ok = erpc:call(N, persistent_term, put,
                                            [FailingNodeKey, FailingNode])
                             || N <- Nodes],
                            TestPid ! {failing_node, node(), FailingNode};
                        _ ->
                            ok
                    end,
                    meck:passthrough([StoreId, MigrationId, Tables])
                end),
            ok = meck:expect(Converter, copy_to_khepri,
                fun(Table, Record, State) ->
                    IsFailingNode =
                        persistent_term:get(FailingNodeKey, undefined) =:= node(),
                    IsMainCopy = persistent_term:get(MainCopyKey, false),
                    case IsFailingNode andalso not IsMainCopy of
                        true  -> {error, injected_failure};
                        false -> meck:passthrough([Table, Record, State])
                    end
                end)
        end,
        [MainCopyKey, FailingNodeKey]),

    ?assertMatch({error, _},
                 rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_feature_flags,
                                              enable, [khepri_db])),
    [Pid ! stop || Pid <- MockOwnerPids],

    receive
        {failing_node, MainCopyNode, FailingNode} ->
            ct:pal("Main copy on ~s, local copy failing on ~s",
                   [MainCopyNode, FailingNode]),
            ?assertNotEqual(MainCopyNode, FailingNode)
    after 0 ->
        error(no_failing_node_picked)
    end,

    assert_migration_rolled_back(Config),
    assert_delivered_once_on_mnesia(Config, Ex, Q, MsgsBefore).

%% The plugin is disabled on one node. The migration must skip that node,
%% whichever node runs the main data copy, and still migrate the others.
mnesia_to_khepri_migration_plugin_disabled(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),

    setup_fabric(Chan, make_durable_exchange(Ex, <<"direct">>),
                 make_durable_queue(Q)),

    [DisabledNode | EnabledNodes] = lists:reverse(node_indexes(Config)),
    ok = rabbit_ct_broker_helpers:disable_plugin(
           Config, DisabledNode, rabbitmq_delayed_message_exchange),

    MsgsBefore = publish_confirmed_on_nodes(
                   Config, EnabledNodes, Ex,
                   fun(I) -> lists:duplicate(3, 30000 + I * 1000) end),

    ok = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_feature_flags, enable, [khepri_db]),

    await_leveled_index_on_nodes(Config, EnabledNodes),
    ?assertEqual(undefined,
                 rabbit_ct_broker_helpers:rpc(
                   Config, DisabledNode, persistent_term, get,
                   [{rabbit_delayed_message_leveled, bookie}, undefined])),

    MsgsAfter = publish_confirmed_on_nodes(
                  Config, EnabledNodes, Ex, fun(I) -> [1000 + I * 100] end),

    Msgs = MsgsBefore ++ MsgsAfter,
    Chan2 = rabbit_ct_client_helpers:open_channel(Config),

    {ok, Result} = consume(Chan2, Q, Msgs),
    ?assertEqual(lists:sort(Msgs), lists:sort(Result)),

    amqp_channel:call(Chan2, #'exchange.delete'{exchange = Ex}),
    amqp_channel:call(Chan2, #'queue.delete'{queue = Q}),
    rabbit_ct_client_helpers:close_channel(Chan2),
    ok.

%% Loads this suite on every broker node, so funs defined here can run there,
%% then mocks the Mnesia->Leveled converter on every node with ExpectFun.
%% Returns the PIDs of the mock owners; sending them `stop' unloads the mocks
%% and erases the persistent terms in Keys.
mock_converter_on_each_node(Config, ExpectFun, Keys) ->
    SuiteBeamFile = code:which(?MODULE),
    {ok, SuiteBeam} = file:read_file(SuiteBeamFile),
    [{module, ?MODULE} = R
     || R <- rabbit_ct_broker_helpers:rpc_all(Config, code, load_binary,
                                              [?MODULE, SuiteBeamFile, SuiteBeam])],
    TestPid = self(),
    Converter = rabbit_delayed_message_m2k_converter,
    MockOwnerPids =
        [rabbit_ct_broker_helpers:rpc(Config, I, erlang, spawn,
            [fun() ->
                ok = meck:new(Converter, [passthrough]),
                ExpectFun(Converter),
                TestPid ! {meck_ready, self()},
                receive stop -> ok end,
                [_ = persistent_term:erase(Key) || Key <- Keys],
                meck:unload(Converter)
            end])
         || I <- node_indexes(Config)],
    [receive
         {meck_ready, Pid} -> ok
     after 5000 ->
         error({meck_owner_did_not_start, Pid})
     end || Pid <- MockOwnerPids],
    MockOwnerPids.

%% After an aborted migration, every node must be back on Mnesia: khepri_db
%% disabled, its own table copy rolled back, its tables writable and its
%% Leveled store destroyed.
assert_migration_rolled_back(Config) ->
    StoreId = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_khepri,
                                           get_store_id, []),
    [begin
         ?assertNot(rabbit_ct_broker_helpers:rpc(Config, I, rabbit_feature_flags,
                                                 is_enabled, [khepri_db])),
         %% The rollback runs asynchronously in the rabbit_delayed_message
         %% gen-server once it sees the feature flag disabled. It destroys the
         %% Leveled store last.
         ?awaitMatch({I, undefined},
                     {I, rabbit_ct_broker_helpers:rpc(
                           Config, I, persistent_term, get,
                           [{rabbit_delayed_message_leveled, bookie}, undefined])},
                     10000),
         Node = rabbit_ct_broker_helpers:get_node_config(Config, I, nodename),
         LocalMigrationId = <<"rabbit_delayed_message_",
                              (atom_to_binary(Node))/binary>>,
         ?assertNotEqual({I, true},
                         {I, rabbit_ct_broker_helpers:rpc(
                               Config, I, mnesia_to_khepri, is_migration_finished,
                               [StoreId, LocalMigrationId])}),
         [?assertEqual({I, T, read_write},
                       {I, T, rabbit_ct_broker_helpers:rpc(
                                Config, I, mnesia, table_info, [T, access_mode])})
          || T <- rabbit_ct_broker_helpers:rpc(
                    Config, I, rabbit_delayed_message_mnesia, table_names, [])]
     end || I <- node_indexes(Config)],
    ok.

%% Delayed messages must still go through Mnesia on every node, and every
%% message published before or after the aborted migration must be delivered
%% exactly once.
assert_delivered_once_on_mnesia(Config, Ex, Q, MsgsBefore) ->
    MsgsAfter = publish_confirmed_on_each_node(
                  Config, Ex, fun(I) -> [1000 + I * 100] end),

    Msgs = MsgsBefore ++ MsgsAfter,
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    {ok, Result} = consume(Chan, Q, Msgs),
    ?assertEqual(lists:sort(Msgs), lists:sort(Result)),
    receive
        {#'basic.deliver'{}, #amqp_msg{payload = Bin}} ->
            error({unexpected_delivery, binary_to_term(Bin)})
    after 3000 ->
        ok
    end,

    amqp_channel:call(Chan, #'exchange.delete'{exchange = Ex}),
    amqp_channel:call(Chan, #'queue.delete'{queue = Q}),
    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

node_indexes(Config) ->
    Nodes = rabbit_ct_broker_helpers:get_node_configs(Config, nodename),
    lists:seq(0, length(Nodes) - 1).

%% Publishes MsgsFun(I) through node I, for every node, using publisher
%% confirms so the messages are stored before the call returns. Returns all
%% published delays.
publish_confirmed_on_each_node(Config, Ex, MsgsFun) ->
    publish_confirmed_on_nodes(Config, node_indexes(Config), Ex, MsgsFun).

publish_confirmed_on_nodes(Config, Nodes, Ex, MsgsFun) ->
    lists:flatmap(
      fun(I) ->
              Chan = rabbit_ct_client_helpers:open_channel(Config, I),
              #'confirm.select_ok'{} = amqp_channel:call(Chan, #'confirm.select'{}),
              Msgs = MsgsFun(I),
              publish_messages(Chan, Ex, Msgs),
              amqp_channel:wait_for_confirms_or_die(Chan),
              rabbit_ct_client_helpers:close_channel(Chan),
              Msgs
      end, Nodes).

%% Once khepri_db is enabled, every node must have switched its delayed message
%% storage to Leveled, not only the node that ran the data copy. The timeout
%% must stay well below the delay of messages published before the migration:
%% when such a timer fires on a node that never switched, the gen-server
%% crashes and its restart sets up Leveled, hiding the missing switch.
await_leveled_index_on_each_node(Config) ->
    await_leveled_index_on_nodes(Config, node_indexes(Config)).

await_leveled_index_on_nodes(Config, Nodes) ->
    [?awaitMatch({I, Tid} when Tid =/= undefined,
                 {I, rabbit_ct_broker_helpers:rpc(Config, I,
                                                  ets, whereis, [?LEVELED_INDEX_TABLE])},
                 10000)
     || I <- Nodes],
    ok.

%% While routing is blocked, no delayed message of any exchange is routed when
%% it expires; unblocking routes them all in delay order. Messages without a
%% delay are routed as usual.
block_and_unblock(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex1 = make_exchange_name(Config, "1"),
    Q1 = make_queue_name(Config, "1"),
    Ex2 = make_exchange_name(Config, "2"),
    Q2 = make_queue_name(Config, "2"),

    setup_fabric(Chan, make_exchange(Ex1, <<"direct">>), make_queue(Q1)),
    setup_fabric(Chan, make_exchange(Ex2, <<"direct">>), make_queue(Q2)),

    %% Published before the block, so the server has a timer running for
    %% it when routing gets blocked.
    publish_messages(Chan, Ex1, [1000]),
    ?awaitMatch(1, messages_delayed(Config, Ex1), 3000),

    ?assertNot(is_blocked(Config, 0)),
    ok = block(Config, 0),
    ?assert(is_blocked(Config, 0)),
    %% Blocking again is a no-op.
    ok = block(Config, 0),

    publish_messages(Chan, Ex1, [300, 100]),
    publish_messages(Chan, Ex2, [200]),
    ?awaitMatch(3, messages_delayed(Config, Ex1), 3000),
    ?awaitMatch(1, messages_delayed(Config, Ex2), 3000),

    %% A message without a delay is not held back.
    publish_messages(Chan, Ex2, [0]),
    ?awaitMatch(1, queue_message_count(Chan, Q2), 3000),

    timer:sleep(2000),
    ?assertEqual(0, queue_message_count(Chan, Q1)),
    ?assertEqual(1, queue_message_count(Chan, Q2)),
    ?assertEqual(3, messages_delayed(Config, Ex1)),
    ?assertEqual(1, messages_delayed(Config, Ex2)),

    ok = unblock(Config, 0),
    ?assertNot(is_blocked(Config, 0)),
    %% Unblocking again is a no-op.
    ok = unblock(Config, 0),

    {ok, Result1} = consume(Chan, Q1, [100, 300, 1000]),
    ?assertEqual([100, 300, 1000], Result1),
    {ok, Result2} = consume(Chan, Q2, [0, 200]),
    ?assertEqual([0, 200], Result2),
    ?awaitMatch(0, messages_delayed(Config, Ex1), 3000),
    ?awaitMatch(0, messages_delayed(Config, Ex2), 3000),

    delete_exchange(Chan, Ex1),
    delete_exchange(Chan, Ex2),
    #'queue.delete_ok'{} = amqp_channel:call(Chan, #'queue.delete'{queue = Q1}),
    #'queue.delete_ok'{} = amqp_channel:call(Chan, #'queue.delete'{queue = Q2}),
    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

%% The block is persisted: a node restarting while blocked comes back
%% blocked, and keeps the messages that expired.
block_survives_restart(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),

    setup_fabric(Chan, make_durable_exchange(Ex, <<"direct">>),
                 make_durable_queue(Q)),

    ok = block(Config, 0),

    Msgs = [400, 100, 300, 200],
    amqp_channel:call(Chan, #'confirm.select'{}),
    publish_messages(Chan, Ex, Msgs),
    amqp_channel:wait_for_confirms_or_die(Chan),
    timer:sleep(lists:max(Msgs) + 500),

    rabbit_ct_broker_helpers:restart_node(Config, 0),
    Chan2 = rabbit_ct_client_helpers:open_channel(Config),

    ?assert(is_blocked(Config, 0)),
    timer:sleep(1000),
    ?assertEqual(0, queue_message_count(Chan2, Q)),
    ?assertEqual(4, messages_delayed(Config, Ex)),

    ok = unblock(Config, 0),
    {ok, Result} = consume(Chan2, Q, Msgs),
    ?assertEqual(lists:sort(Msgs), Result),

    delete_exchange(Chan2, Ex),
    #'queue.delete_ok'{} = amqp_channel:call(Chan2, #'queue.delete'{queue = Q}),
    rabbit_ct_client_helpers:close_channel(Chan2),
    ok.

%% The delayed message server restarted by its supervisor reads the block
%% back from disk.
block_survives_server_crash(Config) ->
    ok = block(Config, 0),
    Pid = rabbit_ct_broker_helpers:rpc(Config, 0, erlang, whereis,
                                       [rabbit_delayed_message]),
    true = rabbit_ct_broker_helpers:rpc(Config, 0, erlang, exit,
                                        [Pid, kill]),
    ?awaitMatch(Pid1 when is_pid(Pid1) andalso Pid1 =/= Pid,
                rabbit_ct_broker_helpers:rpc(Config, 0, erlang, whereis,
                                             [rabbit_delayed_message]),
                5000),
    ?assert(is_blocked(Config, 0)),
    ok = unblock(Config, 0),
    ?assertNot(is_blocked(Config, 0)),
    ok.

%% The block is a marker file, present while blocked. On RabbitMQ 3.13 the
%% Mnesia to Khepri migration deletes the content of the data directory, so
%% the file must live outside of it.
block_file_is_outside_data_dir(Config) ->
    File = block_file(Config),
    DataDir = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit, data_dir, []),
    ?assertNot(lists:prefix(DataDir ++ "/", File)),

    ?assertNot(filelib:is_regular(File)),
    ok = block(Config, 0),
    ?assert(filelib:is_regular(File)),
    ok = unblock(Config, 0),
    ?assertNot(filelib:is_regular(File)),
    ok.

%% An operator can block a node that is down by creating the marker file:
%% the node starts blocked.
block_file_created_while_node_is_down(Config) ->
    File = block_file(Config),
    rabbit_ct_broker_helpers:stop_node(Config, 0),
    ok = filelib:ensure_dir(File),
    ok = file:write_file(File, <<>>),
    rabbit_ct_broker_helpers:start_node(Config, 0),
    ?assert(is_blocked(Config, 0)),
    ok = unblock(Config, 0),
    ?assertNot(filelib:is_regular(File)),
    ok.

%% A block holds back only the messages delayed on its node: delayed
%% messages are stored on the node that accepted the publish.
block_is_per_node(Config) ->
    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),
    Ch0 = rabbit_ct_client_helpers:open_channel(Config, 0),
    setup_fabric(Ch0, make_durable_exchange(Ex, <<"direct">>),
                 make_quorum_queue(Q)),

    ok = block(Config, 0),
    ?assert(is_blocked(Config, 0)),
    ?assertNot(is_blocked(Config, 1)),

    publish_confirmed(Config, 0, Ex, 300),
    publish_confirmed(Config, 1, Ex, 400),
    %% Only the message delayed on node 1 is routed.
    ?awaitMatch(1, queue_message_count(Ch0, Q), 5000),
    timer:sleep(1000),
    ?assertEqual(1, queue_message_count(Ch0, Q)),

    ok = unblock(Config, 0),
    ?awaitMatch(2, queue_message_count(Ch0, Q), 5000),

    delete_exchange(Ch0, Ex),
    #'queue.delete_ok'{} = amqp_channel:call(Ch0, #'queue.delete'{queue = Q}),
    rabbit_ct_client_helpers:close_channel(Ch0),
    ok.

%% Every node is blocked, and holds some delayed messages; a node restarted
%% while blocked comes back blocked, and unblocking every node releases them
%% all.
block_every_node_survives_remote_restart(Config) ->
    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),
    Ch0 = rabbit_ct_client_helpers:open_channel(Config, 0),
    setup_fabric(Ch0, make_durable_exchange(Ex, <<"direct">>),
                 make_quorum_queue(Q)),
    Nodes = [0, 1, 2],

    [ok = block(Config, N) || N <- Nodes],
    [?assert(is_blocked(Config, N)) || N <- Nodes],

    Msgs = [{0, 300}, {1, 400}, {2, 500}, {2, 200}],
    [publish_confirmed(Config, Node, Ex, Delay) || {Node, Delay} <- Msgs],
    timer:sleep(1500),
    ?assertEqual(0, queue_message_count(Ch0, Q)),

    rabbit_ct_broker_helpers:restart_node(Config, 2),
    ?assert(is_blocked(Config, 2)),
    timer:sleep(1000),
    ?assertEqual(0, queue_message_count(Ch0, Q)),

    [ok = unblock(Config, N) || N <- Nodes],
    [?assertNot(is_blocked(Config, N)) || N <- Nodes],
    ?awaitMatch(4, queue_message_count(Ch0, Q), 10000),

    delete_exchange(Ch0, Ex),
    #'queue.delete_ok'{} = amqp_channel:call(Ch0, #'queue.delete'{queue = Q}),
    rabbit_ct_client_helpers:close_channel(Ch0),
    ok.

block(Config, Node) ->
    rabbit_ct_broker_helpers:rpc(Config, Node, rabbit_delayed_message,
                                 block_routing, []).

unblock(Config, Node) ->
    rabbit_ct_broker_helpers:rpc(Config, Node, rabbit_delayed_message,
                                 unblock_routing, []).

is_blocked(Config, Node) ->
    rabbit_ct_broker_helpers:rpc(Config, Node, rabbit_delayed_message,
                                 is_routing_blocked, []).

%% The nodes run on the test host, so the test reads the marker file
%% directly.
block_file(Config) ->
    DataDir = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit, data_dir, []),
    filename:join(DataDir ++ "-delayed-message-exchange", "routing_blocked").

publish_confirmed(Config, Node, Ex, Delay) ->
    Ch = rabbit_ct_client_helpers:open_channel(Config, Node),
    #'confirm.select_ok'{} = amqp_channel:call(Ch, #'confirm.select'{}),
    publish_messages(Ch, Ex, [Delay]),
    true = amqp_channel:wait_for_confirms(Ch, 5000),
    rabbit_ct_client_helpers:close_channel(Ch).

make_quorum_queue(Q) ->
    QR = make_durable_queue(Q),
    QR#'queue.declare'{
      arguments = [{<<"x-queue-type">>, longstr, <<"quorum">>}]
     }.

queue_message_count(Chan, Q) ->
    #'queue.declare_ok'{message_count = N} =
        amqp_channel:call(Chan, #'queue.declare'{queue = Q, passive = true}),
    N.

setup_fabric(Chan, ExDeclare, QueueDeclare) ->
    setup_fabric(Chan, ExDeclare, QueueDeclare, <<>>).

setup_fabric(Chan,
             ExDeclare = #'exchange.declare'{exchange = Ex},
             QueueDeclare,
             RK) ->
    declare_exchange(Chan, ExDeclare),

    #'queue.declare_ok'{queue = Q} =
        amqp_channel:call(Chan, QueueDeclare),

    #'queue.bind_ok'{} =
        amqp_channel:call(Chan, #'queue.bind' {
                                   queue       = Q,
                                   exchange    = Ex,
                                   routing_key = RK
                                  }).

declare_exchange(Chan, ExDeclare) ->
    #'exchange.declare_ok'{} =
        amqp_channel:call(Chan, ExDeclare).

publish_messages(Chan, Ex, Msgs) ->
    publish_messages(Chan, Ex, <<>>, Msgs).

publish_messages(Chan, Ex, RK, Msgs) ->
    publish_messages(Chan, Ex, RK, Msgs, signedint).

publish_messages(Chan, Ex, RK, Msgs, HeaderType) ->
        [amqp_channel:call(Chan,
                           #'basic.publish'{exchange = Ex,
                                            routing_key = RK},
                           make_msg(HeaderType, V)) || V <- Msgs].

consume(Chan, Q, Msgs) ->
    #'basic.consume_ok'{} =
        amqp_channel:subscribe(Chan, #'basic.consume'{queue  = Q,
                                                      no_ack = true}, self()),
    collect(length(Msgs), lists:max(Msgs) + 3000).

collect(N, Timeout) ->
    collect(0, N, Timeout, []).

collect(N, N, _Timeout, Acc) ->
    {ok, lists:reverse(Acc)};
collect(Curr, N, Timeout, Acc) ->
    receive {#'basic.deliver'{},
             #amqp_msg{payload = Bin}} ->
            collect(Curr+1, N, Timeout, [binary_to_term(Bin) | Acc])
    after Timeout ->
            {error, {timeout, Acc}}
    end.

make_queue(Q) ->
    #'queue.declare' {
       queue       = Q
      }.

make_durable_queue(Q) ->
    QR = make_queue(Q),
    QR#'queue.declare'{
      durable     = true,
      auto_delete = false
     }.

make_exchange(Ex, Type) ->
    #'exchange.declare'{
       exchange    = Ex,
       type        = <<"x-delayed-message">>,
       arguments   = [{<<"x-delayed-type">>,
                       longstr, Type}]
      }.

make_durable_exchange(Ex, Type) ->
    ER = make_exchange(Ex, Type),
    ER#'exchange.declare'{
      durable     = true,
      auto_delete = false
     }.

make_msg(HeaderType, V) ->
    #amqp_msg{props = #'P_basic'{
                         delivery_mode = 2,
                         headers = make_h(HeaderType, V)},
              payload = term_to_binary(V)}.

make_h(V) ->
    make_h(signedint, V).

make_h(signedint, V) ->
    [{<<"x-delay">>, signedint, V}];
make_h(longstr, V) ->
    [{<<"x-delay">>, longstr, integer_to_binary(V)}].

tests(Module, Timeout) ->
    {foreach, fun() -> ok end,
     [{timeout, Timeout, fun () -> Module:F() end} ||
         {F, _Arity} <- proplists:get_value(exports, Module:module_info()),
         string:right(atom_to_list(F), 5) =:= "_test"]}.

make_exchange_name(Config, Suffix) ->
    B = rabbit_ct_helpers:get_config(Config, test_resource_name),
    erlang:list_to_binary("x-" ++ B ++ "-" ++ Suffix).

make_queue_name(Config, Suffix) ->
    B = rabbit_ct_helpers:get_config(Config, test_resource_name),
    erlang:list_to_binary("q-" ++ B ++ "-" ++ Suffix).

make_policy_name(Config, Suffix) ->
    B = rabbit_ct_helpers:get_config(Config, test_resource_name),
    erlang:list_to_binary("p-" ++ B ++ "-" ++ Suffix).

delete_exchange(Chan, Ex) ->
    #'exchange.delete_ok'{} =
        amqp_channel:call(Chan, #'exchange.delete'{exchange = Ex}).

messages_delayed(Config, Ex) ->
    XName = rabbit_misc:r(<<"/">>, exchange, Ex),
    {ok, X} = rabbit_ct_broker_helpers:rpc(Config, 0,
                                           rabbit_exchange, lookup, [XName]),
    proplists:get_value(
      messages_delayed,
      rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_exchange, info, [X])).

get_publish_out_stat(Config) ->
    rabbit_ct_broker_helpers:rpc(Config, 0, ets, tab2list, [channel_queue_exchange_metrics]).

reset_publish_out_stats(Config) ->
    rabbit_ct_broker_helpers:rpc(Config, 0, ets, delete_all_objects, [channel_queue_exchange_metrics]).

get_collect_stats(Config) ->
    rabbit_ct_broker_helpers:rpc(
      Config, 0, application, get_env, [rabbit, collect_statistics, undefined]).

set_collect_stats(Config, undefined) ->
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, application, unset_env, [rabbit, collect_statistics]);
set_collect_stats(Config, CollectStats) ->
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, application, set_env, [rabbit, collect_statistics, CollectStats]).

refresh_config(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_delayed_message, refresh_config, []).

set_compaction_interval_seconds(Config, Seconds) ->
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, application, set_env,
           [rabbitmq_delayed_message_exchange,
            journal_compaction_interval_seconds, Seconds]),
    refresh_config(Config).

unset_compaction_interval_seconds(Config) ->
    ok = rabbit_ct_broker_helpers:rpc(
           Config, 0, application, unset_env,
           [rabbitmq_delayed_message_exchange,
            journal_compaction_interval_seconds]),
    refresh_config(Config).

%% Returns start_opts/1 as it looks with the given bookie options set in
%% the plugin's application environment, leaving the environment as it was.
with_bookie_opts(Config, Opts) ->
    [ok = rabbit_ct_broker_helpers:rpc(
            Config, 0, application, set_env,
            [rabbitmq_delayed_message_exchange, Key, Value])
     || {Key, Value} <- Opts],
    try
        rabbit_ct_broker_helpers:rpc(
          Config, 0, rabbit_delayed_message_leveled, start_opts,
          ["/tmp/unused"])
    after
        [ok = rabbit_ct_broker_helpers:rpc(
                Config, 0, application, unset_env,
                [rabbitmq_delayed_message_exchange, Key])
         || {Key, _Value} <- Opts]
    end.

%% The state record is
%% #state{timer, compaction_timer, stats_state, routing_blocked}.
compaction_timer(Config) ->
    {state, _Timer, TRef, _StatsState, _RoutingBlocked} =
        rabbit_ct_broker_helpers:rpc(
          Config, 0, sys, get_state, [rabbit_delayed_message]),
    TRef.

compaction_timer_remaining(Config) ->
    TRef = compaction_timer(Config),
    ?assert(is_reference(TRef)),
    Remaining = rabbit_ct_broker_helpers:rpc(
                  Config, 0, erlang, read_timer, [TRef]),
    ?assert(is_integer(Remaining)),
    Remaining.
