import threading
import pyads

client_id = 15
location_id = 7
zone_id = 11
zone_name = ""

controller_port = 851  # use 801 for tc2, use 851 for tc3
plc_val_prefix = "."  # use . for tc2, use .GVL for tc3

sendMqttData = False
_mqtt_send_event = threading.Event()


def request_mqtt_publish():
    """Signal the polling loop in a thread-safe way to publish the next snapshot."""
    global sendMqttData
    sendMqttData = True
    _mqtt_send_event.set()


def consume_mqtt_publish_request():
    """Atomically check and clear any pending MQTT publish request."""
    global sendMqttData
    if _mqtt_send_event.is_set() or sendMqttData:
        _mqtt_send_event.clear()
        sendMqttData = False
        return True
    return False


mqttSendable = None
data_sendable = {
    "device_type": "waterTanks",
    "data": {},
}

mqtt_broker_details = {
    "server_url": "k0779d26.ala.asia-southeast1.emqxsl.com",
    "user": "centaurus_octopus",
    "pass": "#cent@uru$_0ct0pus#",
    "port": 8883,
    "ssl_port": 8883,
    "websockets_port": 8084,
}

email_details = {
    "url": "https://l94nyfvaf3.execute-api.ap-south-1.amazonaws.com/v1/device_update_status",
    "username": "quantum_email_alerts_username",
    "password": "pwd_email_alerts_user",
}

parameter_list = [
    
    {
        "device_type" : "waterTanks",
        "mqtt_topic" : "centaurusWaterTanks",
        "table" : "centaurus_water_tanks",
        "frequency" : 36000,
        "counter" : 0,
        "controllers" : [
            # Domestic Tanks
            {
                "controller_name": "DOMESTIC_PLC_PANEL",
                "controller_net_id": '192.168.20.69.1.1',
                "dbWrite" : True,
                "controllerObj": None,
                "items":[
                    {
                        "id" : "AwingOverHeadDomesticTank",
                        "name" : "A Wing Overhead Domestic Tank",
                        "parameters" : [
                            {
                                "PLCVariableName" : "overHeadDomesticTankLevelTotalCapacity3",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "AwingOverHeadDomesticTankTotalCapacity",
                            },
                            {
                                "PLCVariableName" : "overHeadDomesticTankLevelPercentage3",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "AwingOverHeadDomesticTankLevelPercentage",
                                "columnName" : "tank_level_percentage"
                            },
                            {
                                "PLCVariableName" : "overHeadDomesticTankLiters3",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "AwingOverHeadDomesticTankLiters",
                                "columnName" : "tank_level_litres"
                            },
                            {
                                "PLCVariableName" : "overHeadDomesticTankTrend3",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "AwingOverHeadDomesticTankTrend"
                                
                            }
                        ]
                    },
                    {
                        "id" : "BwingOverHeadDomesticTank",
                        "name" : "B Wing Overhead Domestic Tank",
                        "parameters" : [
                            {
                                "PLCVariableName" : "overHeadDomesticTankLevelTotalCapacity5",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "BwingOverHeadDomesticTankLevelTotalCapacity",
                            },
                            {
                                "PLCVariableName" : "overHeadDomesticTankLevelPercentage5",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "BwingOverHeadDomesticTankLevelPercentage",
                                "columnName" : "tank_level_percentage"
                            },
                            {
                                "PLCVariableName" : "overHeadDomesticTankLiters5",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "BwingOverHeadDomesticTankLiters",
                                "columnName" : "tank_level_litres"
                            },
                            {
                                "PLCVariableName" : "overHeadDomesticTankTrend5",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "BwingOverHeadDomesticTankTrend"
                                
                            }
                        ]
                    },
                    {
                        "id" : "underGroundDomesticTank",
                        "name" : "Underground Domestic Tank",
                        "parameters" : [
                            {
                                "PLCVariableName" : "underGroundDomesticTankLevelTotalCapacity1",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "underGroundDomesticTankLevelTotalCapacity",
                            },
                            {
                                "PLCVariableName" : "underGroundDomesticTankLevelPercentage1",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "underGroundDomesticTankLevelPercentage",
                                "columnName" : "tank_level_percentage"
                            },
                            {
                                "PLCVariableName" : "underGroundDomesticTankLiters1",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "underGroundDomesticTankLiters",
                                "columnName" : "tank_level_litres"
                            },
                            {
                                "PLCVariableName" : "underGroundDomesticTankTrend1",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "underGroundDomesticTankTrend"
                                
                            }
                        ]
                    },
                    {
                        "id" : "underGroundFireTank",
                        "name" : "Underground Fire Tank",
                        "parameters" : [
                            {
                                "PLCVariableName" : "underGroundFireTank1LevelTotalCapacity",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "underGroundFireTankLevelTotalCapacity",
                            },
                            {
                                "PLCVariableName" : "underGroundFireTank1LevelPercentage",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "underGroundFireTankLevelPercentage",
                                "columnName" : "tank_level_percentage"
                            },
                            {
                                "PLCVariableName" : "underGroundFireTank1Liters",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "underGroundFireTankLiters",
                                "columnName" : "tank_level_litres"
                            },
                            {
                                "PLCVariableName" : "underGroundFireTank1Trend",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "underGroundFireTankTrend"
                                
                            }
                        ]
                    },
                    {
                        "id" : "BwingUnderGroundRawTank",
                        "name" : "B Wing Underground Raw Tank",
                        "parameters" : [
                            {
                                "PLCVariableName" : "underGroundRawTankLevelTotalCapacity",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "BwingUnderGroundRawTankLevelTotalCapacity",
                            },
                            {
                                "PLCVariableName" : "underGroundRawTankLevelPercentage",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "BwingUnderGroundRawTankLevelPercentage",
                                "columnName" : "tank_level_percentage"
                            },
                            {
                                "PLCVariableName" : "underGroundRawTankLiters",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "BwingUnderGroundRawTankLiters",
                                "columnName" : "tank_level_litres"
                            },
                            {
                                "PLCVariableName" : "underGroundRawTankTrend",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "BwingUnderGroundRawTankTrend"
                                
                            }
                        ]
                    },
                   
                ]
            }, #end of 1st controller

            # Flushing Tanks
            {
                "controller_name": "FLUSHING-CX",
                "controller_net_id": '192.168.20.71.1.1',
                "dbWrite" : True,
                "controllerObj": None,
                "items":[
                    
                    {
                        "id" : "AwingOverHeadFlushTank",
                        "name" : "A Wing Overhead Flush Tank",
                        "parameters" : [
                            {
                                "PLCVariableName" : "overHeadFlushTankLevelTotalCapacity3",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "AwingOverHeadFlushTankLevelTotalCapacity"
                            },
                            {
                                "PLCVariableName" : "overHeadFlushTankLevelPercentage3",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "AwingOverHeadFlushTankLevelPercentage",
                                "columnName" : "tank_level_percentage"
                            },
                            {
                                "PLCVariableName" : "overHeadFlushTankLiters3",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "AwingOverHeadFlushTankLiters",
                                "columnName" : "tank_level_litres"
                            },
                            {
                                "PLCVariableName" : "overHeadFlushTankTrend3",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "AwingOverHeadFlushTankTrend"
                                
                            }

                        ]
                    },
                    {
                        "id" : "BwingOverHeadFlushTank",
                        "name" : "B Wing Overhead Flush Tank",
                        "parameters" : [
                            {
                                "PLCVariableName" : "overHeadFlushTankLevelTotalCapacity5",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "BwingOverHeadFlushTankLevelTotalCapacity"
                            },
                            {
                                "PLCVariableName" : "overHeadFlushTankLevelPercentage5",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "BwingOverHeadFlushTankLevelPercentage",
                                "columnName" : "tank_level_percentage"
                            },
                            {
                                "PLCVariableName" : "overHeadFlushTankLiters5",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "BwingOverHeadFlushTankLiters",
                                "columnName" : "tank_level_litres"
                            },
                            {
                                "PLCVariableName" : "overHeadFlushTankTrend5",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "BwingOverHeadFlushTankTrend"
                                
                            }

                        ]
                    },

                    {
                        "id" : "underGroundFlushTank",
                        "name" : "Underground Flush Tank",
                        "parameters" : [
                            {
                                "PLCVariableName" : "underGroundFlushTankLevelTotalCapacity1",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "underGroundFlushTankLevelTotalCapacity"
                            },
                            {
                                "PLCVariableName" : "underGroundFlushTankLevelPercentage1",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "underGroundFlushTankLevelPercentage",
                                "columnName" : "tank_level_percentage"
                            },
                            {
                                "PLCVariableName" : "underGroundFlushTankLiters1",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "underGroundFlushTankLiters",
                                "columnName" : "tank_level_litres"
                            },
                            {
                                "PLCVariableName" : "underGroundFlushTankTrend1",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "underGroundFlushTankTrend"
                              
                            }
                        ]
                    },

                    {
                        "id" : "underGroundSTPTank",
                        "name" : "Underground STP Tank",
                        "parameters" : [
                            {
                                "PLCVariableName" : "underGroundStpTank1LevelTotalCapacity",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "underGroundStpTankLevelTotalCapacity"
                            },
                            {
                                "PLCVariableName" : "underGroundStpTank1LevelPercentage",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "underGroundStpTankLevelPercentage",
                                "columnName" : "tank_level_percentage"
                            },
                            {
                                "PLCVariableName" : "underGroundStpTank1Liters",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "underGroundStpTankLiters",
                                "columnName" : "tank_level_litres"
                            },
                            {
                                "PLCVariableName" : "underGroundStpTank1Trend",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "underGroundStpTankTrend"
                              
                            }
                        ]
                    },

                    {
                        "id" : "underGroundHVACTank",
                        "name" : "Underground HVAC Tank",
                        "parameters" : [
                            {
                                "PLCVariableName" : "underGroundHvacTankLevelTotalCapacity",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "underGroundHvacTankLevelTotalCapacity"
                            },
                            {
                                "PLCVariableName" : "underGroundHvacTankLevelPercentage",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "underGroundHvacTankLevelPercentage",
                                "columnName" : "tank_level_percentage"
                            },
                            {
                                "PLCVariableName" : "underGroundHvacTankLiters",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "underGroundHvacTankLiters",
                                "columnName" : "tank_level_litres"
                            },
                            {
                                "PLCVariableName" : "underGroundHvacTankTrend",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "underGroundHvacTankTrend"
                              
                            }
                        ]
                    },

                    
                    

                    
                ]

            }, #end of 2nd controller

            # Fire Tanks 

            # OVER HEAD FIRE TANK 1 LEVEL SENSOR VARIABLES Location : B Wing Above Service lift Looby
            {
                "controller_name": "OH-FF-RISER-ST1-CX",
                "controller_net_id": '192.168.20.91.1.1',
                "dbWrite" : True,
                "controllerObj": None,
                "items":[
                    {
                        "id" : "overHeadFireTank1",
                        "name" : "OverHead Fire Tank 1",
                        "parameters" : [
                             {
                                "PLCVariableName" : "overHeadFireTank1LevelTotalCapacity",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "overHeadFireTank1LevelTotalCapacity",
                            },
                            {
                                "PLCVariableName" : "overHeadFireTank1LevelPercentage",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "overHeadFireTank1LevelPercentage",
                                "columnName" : "tank_level_percentage"
                            },
                            {
                                "PLCVariableName" : "overHeadFireTank1Liters",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "overHeadFireTank1Liters",
                                "columnName" : "tank_level_litres"
                            },
                            {
                                "PLCVariableName" : "overHeadFireTank1Trend",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "overHeadFireTank1Trend"
                                
                            }

                        ]
                        # "id" : "aWingServiceLiftLobbyOverHeadFireTank",
                        # "name" : "A Wing Service Lift Lobby OverHead Fire Tank",
                        # "parameters" : [
                        #     {
                        #         "PLCVariableName" : "aWingServiceLiftLobbyOverHeadFireTankLevelTotalCapacity1",
                        #         "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                        #         "MQTTVariableName" : "aWingServiceLiftLobbyOverHeadFireTankTotalCapacity",
                        #     },
                        #     {
                        #         "PLCVariableName" : "aWingServiceLiftLobbyOverHeadFireTankLevelPercentage1",
                        #         "PLCVariableDataType" : pyads.PLCTYPE_INT,
                        #         "MQTTVariableName" : "aWingServiceLiftLobbyOverHeadFireTankLevelPercentage",
                        #         "columnName" : "tank_level_percentage"
                        #     },
                        #     {
                        #         "PLCVariableName" : "aWingServiceLiftLobbyOverHeadFireTankLiters1",
                        #         "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                        #         "MQTTVariableName" : "aWingServiceLiftLobbyOverHeadFireTankLiters",
                        #         "columnName" : "tank_level_litres"
                        #     },
                        #     {
                        #         "PLCVariableName" : "aWingServiceLiftLobbyOverHeadFireTankTrend1",
                        #         "PLCVariableDataType" : pyads.PLCTYPE_INT,
                        #         "MQTTVariableName" : "aWingServiceLiftLobbyOverHeadFireTankTrend"
                                
                        #     }
                        # ]
                    },
                    
                   
                ]
            }, #end of 3rd controller

            # OVER HEAD FIRE TANK 2 LEVEL SENSOR VARIABLES Location : B Wing Above cafe Side
            {
                "controller_name": "OH-FF-RISER-ST2-CX",
                "controller_net_id": '192.168.20.92.1.1',
                "dbWrite" : True,
                "controllerObj": None,
                "items":[
                    {
                        "id" : "overHeadFireTank2",
                        "name" : "OverHead Fire Tank 2",
                        "parameters" : [
                            {
                                "PLCVariableName" : "overHeadFireTank2LevelTotalCapacity",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "overHeadFireTank2LevelTotalCapacity",
                            },
                            {
                                "PLCVariableName" : "overHeadFireTank2LevelPercentage",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "overHeadFireTank2LevelPercentage",
                                "columnName" : "tank_level_percentage"
                            },
                            {
                                "PLCVariableName" : "overHeadFireTank2Liters",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "overHeadFireTank2Liters",
                                "columnName" : "tank_level_litres"
                            },
                            {
                                "PLCVariableName" : "overHeadFireTank2Trend",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "overHeadFireTank2Trend"
                                
                            }

                        ]
                    }
                    # {
                    #     "id" : "aWingStairCase1OverHeadFireTank",
                    #     "name" : "A Wing Staircase 1 OverHead Fire Tank",
                    #     "parameters" : [
                    #         {
                    #             "PLCVariableName" : "aWingStairCase1OverHeadFireTankLevelTotalCapacity1",
                    #             "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                    #             "MQTTVariableName" : "aWingStairCase1OverHeadFireTankTotalCapacity",
                    #         },
                    #         {
                    #             "PLCVariableName" : "aWingStairCase1OverHeadFireTankLevelPercentage1",
                    #             "PLCVariableDataType" : pyads.PLCTYPE_INT,
                    #             "MQTTVariableName" : "aWingStairCase1OverHeadFireTankLevelPercentage",
                    #             "columnName" : "tank_level_percentage"
                    #         },
                    #         {
                    #             "PLCVariableName" : "aWingStairCase1OverHeadFireTankLiters1",
                    #             "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                    #             "MQTTVariableName" : "aWingStairCase1OverHeadFireTankLiters",
                    #             "columnName" : "tank_level_litres"
                    #         },
                    #         {
                    #             "PLCVariableName" : "aWingStairCase1OverHeadFireTankTrend1",
                    #             "PLCVariableDataType" : pyads.PLCTYPE_INT,
                    #             "MQTTVariableName" : "aWingStairCase1OverHeadFireTankTrend"
                                
                    #         }
                    #     ]
                    # },
                    
                   
                ]
            }, #end of 4th controller

            # OVER HEAD FIRE TANK 3 LEVEL SENSOR VARIABLES Location : B Wing Above Service lift Looby
            {
                "controller_name": "OH-FF-RISER-ST3-CX",
                "controller_net_id": '192.168.20.93.1.1',
                "dbWrite" : True,
                "controllerObj": None,
                "items":[
                     {
                        "id" : "overHeadFireTank3",
                        "name" : "OverHead Fire Tank 3",
                        "parameters" : [
                            {
                                "PLCVariableName" : "overHeadFireTank3LevelTotalCapacity",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "overHeadFireTank3LevelTotalCapacity",
                            },
                            {
                                "PLCVariableName" : "overHeadFireTank3LevelPercentage",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "overHeadFireTank3LevelPercentage",
                                "columnName" : "tank_level_percentage"
                            },
                            {
                                "PLCVariableName" : "overHeadFireTank3Liters",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "overHeadFireTank3Liters",
                                "columnName" : "tank_level_litres"
                            },
                            {
                                "PLCVariableName" : "overHeadFireTank3Trend",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "overHeadFireTank3Trend"
                                
                            }
                        ]
                    },
                    
                    # {
                    #     "id" : "bWingStairCase2OverHeadFireTank",
                    #     "name" : "B Wing Staircase 2 OverHead Fire Tank",
                    #     "parameters" : [
                    #         {
                    #             "PLCVariableName" : "bWingStairCase2OverHeadFireTankLevelTotalCapacity1",
                    #             "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                    #             "MQTTVariableName" : "bWingStairCase2OverHeadFireTankTotalCapacity",
                    #         },
                    #         {
                    #             "PLCVariableName" : "bWingStairCase2OverHeadFireTankLevelPercentage1",
                    #             "PLCVariableDataType" : pyads.PLCTYPE_INT,
                    #             "MQTTVariableName" : "bWingStairCase2OverHeadFireTankLevelPercentage",
                    #             "columnName" : "tank_level_percentage"
                    #         },
                    #         {
                    #             "PLCVariableName" : "bWingStairCase2OverHeadFireTankLiters1",
                    #             "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                    #             "MQTTVariableName" : "bWingStairCase2OverHeadFireTankLiters",
                    #             "columnName" : "tank_level_litres"
                    #         },
                    #         {
                    #             "PLCVariableName" : "bWingStairCase2OverHeadFireTankTrend1",
                    #             "PLCVariableDataType" : pyads.PLCTYPE_INT,
                    #             "MQTTVariableName" : "bWingStairCase2OverHeadFireTankTrend"
                                
                    #         }
                    #     ]
                    # },
                    
                   
                ]
            }, #end of 5th controller

            # OVER HEAD FIRE TANK 5 LEVEL SENSOR VARIABLES Location : A Wing Above Service lift Looby
            {
                "controller_name": "OH-FF-RISER-ST5-CX",
                "controller_net_id": '192.168.20.95.1.1',
                "dbWrite" : True,
                "controllerObj": None,
                "items":[
                    {
                        "id" : "overHeadFireTank5",
                        "name" : "OverHead Fire Tank 5",
                        "parameters" : [
                            {
                                "PLCVariableName" : "overHeadFireTank5LevelTotalCapacity",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "overHeadFireTank5LevelTotalCapacity",
                            },
                            {
                                "PLCVariableName" : "overHeadFireTank5LevelPercentage",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "overHeadFireTank5LevelPercentage",
                                "columnName" : "tank_level_percentage"
                            },
                            {
                                "PLCVariableName" : "overHeadFireTank5Liters",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "overHeadFireTank5Liters",
                                "columnName" : "tank_level_litres"
                            },
                            {
                                "PLCVariableName" : "overHeadFireTank5Trend",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "overHeadFireTank5Trend"
                                
                            }
                        ]
                    },
                    

                    # {
                    #     "id" : "bWingServiceLiftLobbyOverHeadFireTank",
                    #     "name" : "B Wing Service Lift Lobby OverHead Fire Tank",
                    #     "parameters" : [
                    #         {
                    #             "PLCVariableName" : "bWingServiceLiftLobbyOverHeadFireTankLevelTotalCapacity1",
                    #             "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                    #             "MQTTVariableName" : "bWingServiceLiftLobbyOverHeadFireTankTotalCapacity",
                    #         },
                    #         {
                    #             "PLCVariableName" : "bWingServiceLiftLobbyOverHeadFireTankLevelPercentage1",
                    #             "PLCVariableDataType" : pyads.PLCTYPE_INT,
                    #             "MQTTVariableName" : "bWingServiceLiftLobbyOverHeadFireTankLevelPercentage",
                    #             "columnName" : "tank_level_percentage"
                    #         },
                    #         {
                    #             "PLCVariableName" : "bWingServiceLiftLobbyOverHeadFireTankLiters1",
                    #             "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                    #             "MQTTVariableName" : "bWingServiceLiftLobbyOverHeadFireTankLiters",
                    #             "columnName" : "tank_level_litres"
                    #         },
                    #         {
                    #             "PLCVariableName" : "bWingServiceLiftLobbyOverHeadFireTankTrend1",
                    #             "PLCVariableDataType" : pyads.PLCTYPE_INT,
                    #             "MQTTVariableName" : "bWingServiceLiftLobbyOverHeadFireTankTrend"
                                
                    #         }
                    #     ]
                    # },
                    
                   
                ]
            }, #end of 6th controller

            
            # # ///OVER HEAD FIRE TANK 4 LEVEL SENSOR VARIABLES Location :Terrace main lift lobby
            {
                "controller_name": "OH-TFA2-B-WING-CX",
                "controller_net_id": '192.168.20.87.1.1',
                "dbWrite" : True,
                "controllerObj": None,
                "items":[
                    {
                        "id" : "overHeadFireTank4",
                        "name" : "OverHead Fire Tank 4",
                        "parameters" : [
                            {
                                "PLCVariableName" : "overHeadFireTank4LevelTotalCapacity",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "overHeadFireTank4LevelTotalCapacity",
                            },
                            {
                                "PLCVariableName" : "overHeadFireTank4LevelPercentage",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "overHeadFireTank4LevelPercentage",
                                "columnName" : "tank_level_percentage"
                            },
                            {
                                "PLCVariableName" : "overHeadFireTank4Liters",
                                "PLCVariableDataType" : pyads.PLCTYPE_DINT,
                                "MQTTVariableName" : "overHeadFireTank4Liters",
                                "columnName" : "tank_level_litres"
                            },
                            {
                                "PLCVariableName" : "overHeadFireTank4Trend",
                                "PLCVariableDataType" : pyads.PLCTYPE_INT,
                                "MQTTVariableName" : "overHeadFireTank4Trend"
                                
                            }
                        ]
                    },
                    
                   
                ]
            }, #end of 7th controller
            


           

            

          

            




           


        ]
    }
]    



pyads_datatype_map = {
    'REAL' : pyads.PLCTYPE_REAL,
    'BOOL' : pyads.PLCTYPE_BOOL
}

previous_temperature_reading = 0
temperature_difference_trigger = 0.005
fan_trigger_temperature = 30
fan_mode = 0 #0- auto,1-manual
fan_status=0