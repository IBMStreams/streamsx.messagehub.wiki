This MessageHub toolkit will contain two operators to enable faster connectivity to the BlueMix MessageHub service. These operators include: 

 * **MessageHubConsumer** - this operator is a wrapper around the `KafkaConsumer` operator
 * **MessageHubProducer** - this operator is a wrapper around the `KafkaProducer` operator

The goal of these operators is to make connectivity to the MessageHub service as simple as possible and with minimal setup from the user. 

To accomplish this goal, the operators will provide the following functionality: 

 * Sets a default value for the **appConfigName** parameter to `messagehub`. Users can specify connectivity properties (i.e. bootstrap.servers, sasl.jaas.config, etc) in an application configuration named `messagehub` and the operator will automatically read those properties without the user needing to specify a value the **appConfigName** parameter. 
 * In addition to setting a default value for the **appConfigName** parameter, the operator will look for a special property named `messagehub.creds` in the application configuration. Users can store the entire MessageHub credentials JSON in this property. The operator will parse the JSON and automatically configure all of the necessary properties in order to connect to MessageHub. 
 * A new parameter called **messageHubCredsFile** will be provided to allow the user to store the MessageHub credentials JSON in a file rather than in an application configuration. This parameter is useful for users who want to test and debug their applications while running in standalone mode.

### Parameters

| Parameter Name | Default | Description |
| --- | --- | --- |
| messageHubCredsFile | `etc/messagehub.json` | Specifies the name of the file that contains the entire MessageHub credentials JSON. By default, this parameter will look for a file named `messagehub.json` in the applications `etc` directory. |