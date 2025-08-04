import { API_KEYS } from "../constants";

export const pick=(obj,...args)=>({
    ...args.reduce((res, key) => ({...res, [key]: obj[key] }), {}),
});

export const sendResponseMessage = (connection, messageObj) => {
    return connection.write(Buffer.concat(Object.values(messageObj)));
};

export const apiVersionResponseFields = (version)=>{
    const defaultFields=[
        "correlationId",
        "errorCode",
        "apiKeyLength",
        ...Object.keys(API_KEYS).map((key) => `${key}Versions`),
    ];
    switch(version){
        case 0:
            return defaultFields;
        case 1:
        case 2:
            return[...defaultFields, "throttleTimeMs"];
        case 3:
        case 4:
            return [...defaultFields, "throttleTimeMs", "tagBuffer"];
    }
};

export const calculateMessageize=(message,requestVesion)=>{
    return Buffer.concat(
        Object.values(
            pick(message, ...apiVersionResponseMessage(requestVesion)),
        ),
    ).length;
};