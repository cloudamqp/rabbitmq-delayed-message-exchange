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

all() ->
    [
      {group, non_parallel_tests},
      {group, fine_stats}
    ].

groups() ->
    [
      {non_parallel_tests, [], [
                                wrong_exchange_argument_type,
                                exchange_argument_type_not_self,
                                routing_topic,
                                routing_direct,
                                routing_fanout,
                                e2e_nodelay,
                                e2e_delay,
                                delay_order,
                                delayed_messages_count,
                                node_restart_before_delay_expires,
                                node_restart_after_delay_expires,
                                no_message_for_index,
                                string_delay_header,
                                block_and_unblock,
                                block_survives_restart,
                                block_survives_server_crash,
                                block_file_is_outside_data_dir,
                                block_file_created_while_node_is_down,
                                block_after_hot_load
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
    Config1 = rabbit_ct_helpers:set_config(Config, [
        {rmq_nodename_suffix, ?MODULE}
      ]),
    rabbit_ct_helpers:run_setup_steps(Config1,
      rabbit_ct_broker_helpers:setup_steps() ++
      rabbit_ct_client_helpers:setup_steps()).

end_per_suite(Config) ->
    rabbit_ct_helpers:run_teardown_steps(Config,
      rabbit_ct_client_helpers:teardown_steps() ++
      rabbit_ct_broker_helpers:teardown_steps()).

init_per_group(fine_stats, Config) ->
    CollectStatsOrig = get_collect_stats(Config),
    set_collect_stats(Config, fine),
    refresh_config(Config),
    [{collect_statistics, fine}, {collect_statistics_orig, CollectStatsOrig}|Config];
init_per_group(_, Config) ->
    Config.

end_per_group(fine_stats, Config) ->
    CollectStatsOrig = rabbit_ct_helpers:get_config(Config, collect_statistics_orig),
    set_collect_stats(Config, CollectStatsOrig),
    refresh_config(Config),
    Config;
end_per_group(_, Config) ->
    Config.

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
       Testcase =:= block_after_hot_load ->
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

    rabbit_ct_broker_helpers:clear_policy(Config, 0, PolicyName),
    rabbit_ct_client_helpers:close_channel(Chan),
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

no_message_for_index(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),

    setup_fabric(Chan, make_durable_exchange(Ex, <<"direct">>),
                 make_durable_queue(Q)),

    Msgs = [1000, 2000],

    publish_messages(Chan, Ex, Msgs),

    %% delete the first message, but keep it in the index table
    make_table_corrupted(Config),

    timer:sleep(2000),

    %% the index key with no messages should be ignored/deleted
    %% and the following messages are successfully delivered
    Msgs2 = tl(Msgs),
    {ok, Result} = consume(Chan, Q, Msgs2),
    ?assertEqual(Msgs2, Result),

    amqp_channel:call(Chan, #'exchange.delete' { exchange = Ex }),
    amqp_channel:call(Chan, #'queue.delete' { queue = Q }),

    rabbit_ct_client_helpers:close_channel(Chan),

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
    ?awaitMatch(1, messages_delayed(Config, <<"/">>, Ex1), 3000),

    ?assertNot(is_blocked(Config, 0)),
    ok = block(Config, 0),
    ?assert(is_blocked(Config, 0)),
    %% Blocking again is a no-op.
    ok = block(Config, 0),

    publish_messages(Chan, Ex1, [300, 100]),
    publish_messages(Chan, Ex2, [200]),
    ?awaitMatch(3, messages_delayed(Config, <<"/">>, Ex1), 3000),
    ?awaitMatch(1, messages_delayed(Config, <<"/">>, Ex2), 3000),

    %% A message without a delay is not held back.
    publish_messages(Chan, Ex2, [0]),
    ?awaitMatch(1, queue_message_count(Chan, Q2), 3000),

    timer:sleep(2000),
    ?assertEqual(0, queue_message_count(Chan, Q1)),
    ?assertEqual(1, queue_message_count(Chan, Q2)),
    ?assertEqual(3, messages_delayed(Config, <<"/">>, Ex1)),
    ?assertEqual(1, messages_delayed(Config, <<"/">>, Ex2)),

    ok = unblock(Config, 0),
    ?assertNot(is_blocked(Config, 0)),
    %% Unblocking again is a no-op.
    ok = unblock(Config, 0),

    {ok, Result1} = consume(Chan, Q1, [100, 300, 1000]),
    ?assertEqual([100, 300, 1000], Result1),
    {ok, Result2} = consume(Chan, Q2, [0, 200]),
    ?assertEqual([0, 200], Result2),
    ?awaitMatch(0, messages_delayed(Config, <<"/">>, Ex1), 3000),
    ?awaitMatch(0, messages_delayed(Config, <<"/">>, Ex2), 3000),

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
    ?assertEqual(4, messages_delayed(Config, <<"/">>, Ex)),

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

%% A hot load leaves the server without the block flag in its process
%% dictionary: it reads the marker file then.
block_after_hot_load(Config) ->
    Chan = rabbit_ct_client_helpers:open_channel(Config),

    Ex = make_exchange_name(Config, "1"),
    Q = make_queue_name(Config, "1"),
    setup_fabric(Chan, make_exchange(Ex, <<"direct">>), make_queue(Q)),

    publish_messages(Chan, Ex, [500]),

    ok = rabbit_ct_broker_helpers:add_code_path_to_all_nodes(Config, ?MODULE),
    ok = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, hot_load, []),

    ok = block(Config, 0),
    publish_messages(Chan, Ex, [100]),
    timer:sleep(1500),
    ?assertEqual(0, queue_message_count(Chan, Q)),

    ok = rabbit_ct_broker_helpers:rpc(Config, 0, ?MODULE, hot_load, []),
    ?assert(is_blocked(Config, 0)),

    ok = unblock(Config, 0),
    {ok, Result} = consume(Chan, Q, [100, 500]),
    ?assertEqual([100, 500], Result),

    delete_exchange(Chan, Ex),
    #'queue.delete_ok'{} = amqp_channel:call(Chan, #'queue.delete'{queue = Q}),
    rabbit_ct_client_helpers:close_channel(Chan),
    ok.

%% Runs on the broker node: loads the module again, and clears the flag as
%% a first hot load from v3.13.0 leaves it.
hot_load() ->
    S = rabbit_delayed_message,
    _ = sys:replace_state(S, fun(St) -> erase(routing_blocked), St end),
    {module, S} = c:l(S),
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

queue_message_count(Chan, Q) ->
    #'queue.declare_ok'{message_count = N} =
        amqp_channel:call(Chan, #'queue.declare'{queue = Q, passive = true}),
    N.

delete_exchange(Chan, Ex) ->
    #'exchange.delete_ok'{} =
        amqp_channel:call(Chan, #'exchange.delete'{exchange = Ex}).

messages_delayed(Config, VHost, Ex) ->
    Exchanges = rabbit_ct_broker_helpers:rpc(Config, 0,
                                             rabbit_exchange, info_all, [VHost]),
    XName = rabbit_misc:r(VHost, exchange, Ex),
    [Exchange] = [X || X <- Exchanges, proplists:get_value(name, X) == XName],
    proplists:get_value(messages_delayed, Exchange).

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

make_table_corrupted(Config) ->
    Table = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_delayed_message, table_name, []),
    IndexTable = rabbit_ct_broker_helpers:rpc(Config, 0, rabbit_delayed_message, index_table_name, []),

    FirstKey = rabbit_ct_broker_helpers:rpc(Config, 0, mnesia, dirty_first, [IndexTable]),
    rabbit_ct_broker_helpers:rpc(Config, 0, mnesia, dirty_delete, [Table, FirstKey]).
