window.INDIMQ_OPENAPI = {
 "openapi": "3.1.0",
 "info": {
  "title": "IndiMQ dashboard API",
  "version": "0.1.0",
  "description": "REST API served by the IndiMQ dashboard (`[dashboard]`).\n\n**Authentication:** log in with `POST /api/login` (session cookie), or send `Authorization: Bearer <api token>` (`[[dashboard.api_tokens]]`).\n\n**CSRF:** requests that change something and use the cookie must send `X-Requested-With: indimq`.\n\n**Roles:** `viewer` tokens and users can read; changes need `admin`.\n\n**Errors** are `{\"error\": \"...\"}` with a 4xx/5xx status.",
  "license": {
   "name": "MIT OR Apache-2.0"
  }
 },
 "servers": [
  {
   "url": "/"
  }
 ],
 "security": [
  {
   "bearer": []
  },
  {
   "cookie": []
  }
 ],
 "tags": [
  {
   "name": "Session"
  },
  {
   "name": "Monitoring"
  },
  {
   "name": "Clients"
  },
  {
   "name": "Messages"
  },
  {
   "name": "Access"
  },
  {
   "name": "Listeners"
  },
  {
   "name": "Cluster"
  },
  {
   "name": "Rule engine"
  },
  {
   "name": "Settings"
  },
  {
   "name": "Sparkplug"
  }
 ],
 "paths": {
  "/api/login": {
   "post": {
    "tags": [
     "Session"
    ],
    "summary": "Log in (sets the session cookie)",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "username": {
           "type": "string"
          },
          "role": {
           "type": "string"
          }
         }
        }
       }
      }
     },
     "401": {
      "$ref": "#/components/responses/Error"
     },
     "429": {
      "$ref": "#/components/responses/Error"
     }
    },
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "type": "object",
        "properties": {
         "username": {
          "type": "string"
         },
         "password": {
          "type": "string"
         }
        },
        "required": [
         "username",
         "password"
        ]
       }
      }
     }
    },
    "security": []
   }
  },
  "/api/logout": {
   "post": {
    "tags": [
     "Session"
    ],
    "summary": "Log out",
    "responses": {
     "204": {
      "description": "OK"
     }
    }
   }
  },
  "/api/me": {
   "get": {
    "tags": [
     "Session"
    ],
    "summary": "Who is calling",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Me"
        }
       }
      }
     },
     "401": {
      "$ref": "#/components/responses/Error"
     }
    }
   }
  },
  "/api/overview": {
   "get": {
    "tags": [
     "Monitoring"
    ],
    "summary": "Counters, current rates, listeners and cluster links",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Overview"
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    }
   }
  },
  "/api/metrics": {
   "get": {
    "tags": [
     "Monitoring"
    ],
    "summary": "Chart history",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Metrics"
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "parameters": [
     {
      "name": "range",
      "in": "query",
      "required": false,
      "description": "`1h`, `1d`, `3d`, `7d`, `15d`, `30d` (any `<n>m|h|d`)",
      "schema": {
       "type": "string",
       "default": "1h"
      }
     },
     {
      "name": "points",
      "in": "query",
      "required": false,
      "description": "Most points returned",
      "schema": {
       "type": "integer",
       "default": 720
      }
     }
    ]
   }
  },
  "/api/drops": {
   "get": {
    "tags": [
     "Monitoring"
    ],
    "summary": "Dropped messages by reason, and the clients and peers dropping them",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Drops"
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Like EMQX's `messages.dropped.*`. `no_subscribers` is reported but not counted as dropped."
   }
  },
  "/api/clients": {
   "get": {
    "tags": [
     "Clients"
    ],
    "summary": "List clients and sessions",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "total": {
           "type": "integer"
          },
          "offset": {
           "type": "integer"
          },
          "items": {
           "type": "array",
           "items": {
            "$ref": "#/components/schemas/Client"
           }
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "parameters": [
     {
      "name": "q",
      "in": "query",
      "required": false,
      "description": "Filter by client id, username or address",
      "schema": {
       "type": "string"
      }
     },
     {
      "name": "connected",
      "in": "query",
      "required": false,
      "description": "`1` for connected only",
      "schema": {
       "type": "string"
      }
     },
     {
      "name": "offset",
      "in": "query",
      "required": false,
      "description": "",
      "schema": {
       "type": "integer"
      }
     },
     {
      "name": "limit",
      "in": "query",
      "required": false,
      "description": "At most 500",
      "schema": {
       "type": "integer"
      }
     }
    ]
   }
  },
  "/api/clients/{id}": {
   "get": {
    "tags": [
     "Clients"
    ],
    "summary": "One client: metrics and subscriptions",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/ClientDetail"
        }
       }
      }
     },
     "404": {
      "$ref": "#/components/responses/Error"
     }
    },
    "parameters": [
     {
      "name": "id",
      "in": "path",
      "required": true,
      "description": "Client id",
      "schema": {
       "type": "string"
      }
     }
    ]
   },
   "delete": {
    "tags": [
     "Clients"
    ],
    "summary": "Disconnect a client",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "kicked": {
           "type": "string"
          }
         }
        }
       }
      }
     },
     "404": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "parameters": [
     {
      "name": "id",
      "in": "path",
      "required": true,
      "description": "Client id",
      "schema": {
       "type": "string"
      }
     }
    ]
   }
  },
  "/api/subscriptions": {
   "get": {
    "tags": [
     "Clients"
    ],
    "summary": "List subscriptions",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "total": {
           "type": "integer"
          },
          "items": {
           "type": "array",
           "items": {
            "type": "object",
            "properties": {
             "filter": {
              "type": "string"
             },
             "client_id": {
              "type": "string"
             },
             "connected": {
              "type": "boolean"
             },
             "shared": {
              "type": "boolean"
             }
            }
           }
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "parameters": [
     {
      "name": "q",
      "in": "query",
      "required": false,
      "description": "Filter by topic filter or client id",
      "schema": {
       "type": "string"
      }
     },
     {
      "name": "limit",
      "in": "query",
      "required": false,
      "description": "At most 5000",
      "schema": {
       "type": "integer"
      }
     }
    ]
   }
  },
  "/api/retained": {
   "get": {
    "tags": [
     "Messages"
    ],
    "summary": "Retained messages",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "filter": {
           "type": "string"
          },
          "items": {
           "type": "array",
           "items": {
            "$ref": "#/components/schemas/Message"
           }
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "parameters": [
     {
      "name": "filter",
      "in": "query",
      "required": false,
      "description": "Topic filter",
      "schema": {
       "type": "string",
       "default": "#"
      }
     },
     {
      "name": "limit",
      "in": "query",
      "required": false,
      "description": "At most 2000",
      "schema": {
       "type": "integer"
      }
     }
    ]
   },
   "delete": {
    "tags": [
     "Messages"
    ],
    "summary": "Delete a retained message",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "deleted": {
           "type": "string"
          }
         }
        }
       }
      }
     },
     "404": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "parameters": [
     {
      "name": "topic",
      "in": "query",
      "required": true,
      "description": "Topic",
      "schema": {
       "type": "string"
      }
     }
    ]
   }
  },
  "/api/publish": {
   "post": {
    "tags": [
     "Messages"
    ],
    "summary": "Publish a message (as `$dashboard`, through ACL and plugins)",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "published": {
           "type": "boolean"
          },
          "topic": {
           "type": "string"
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     },
     "403": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "type": "object",
        "properties": {
         "topic": {
          "type": "string"
         },
         "payload": {
          "type": "string"
         },
         "qos": {
          "enum": [
           0,
           1,
           2
          ]
         },
         "retain": {
          "type": "boolean"
         }
        },
        "required": [
         "topic"
        ]
       }
      }
     }
    }
   }
  },
  "/api/live": {
   "get": {
    "tags": [
     "Messages"
    ],
    "summary": "Collect messages on a filter for a short window",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "filter": {
           "type": "string"
          },
          "window_ms": {
           "type": "integer"
          },
          "items": {
           "type": "array",
           "items": {
            "$ref": "#/components/schemas/Message"
           }
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "parameters": [
     {
      "name": "filter",
      "in": "query",
      "required": false,
      "description": "Topic filter",
      "schema": {
       "type": "string",
       "default": "#"
      }
     },
     {
      "name": "max",
      "in": "query",
      "required": false,
      "description": "Most messages",
      "schema": {
       "type": "integer"
      }
     },
     {
      "name": "ms",
      "in": "query",
      "required": false,
      "description": "Window in milliseconds",
      "schema": {
       "type": "integer"
      }
     }
    ]
   }
  },
  "/api/bans": {
   "get": {
    "tags": [
     "Access"
    ],
    "summary": "Active bans",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "items": {
           "type": "array",
           "items": {
            "$ref": "#/components/schemas/Ban"
           }
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    }
   },
   "post": {
    "tags": [
     "Access"
    ],
    "summary": "Ban a client id, username or IP",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "banned": {
           "type": "string"
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "type": "object",
        "properties": {
         "kind": {
          "enum": [
           "client_id",
           "username",
           "ip"
          ]
         },
         "value": {
          "type": "string"
         },
         "seconds": {
          "type": "integer",
          "description": "Omit for a permanent ban"
         },
         "reason": {
          "type": "string"
         }
        },
        "required": [
         "kind",
         "value"
        ]
       }
      }
     }
    }
   },
   "delete": {
    "tags": [
     "Access"
    ],
    "summary": "Lift a ban",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "unbanned": {
           "type": "string"
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     },
     "404": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "parameters": [
     {
      "name": "kind",
      "in": "query",
      "required": true,
      "description": "`client_id`, `username` or `ip`",
      "schema": {
       "type": "string"
      }
     },
     {
      "name": "value",
      "in": "query",
      "required": true,
      "description": "",
      "schema": {
       "type": "string"
      }
     }
    ]
   }
  },
  "/api/acl": {
   "get": {
    "tags": [
     "Access"
    ],
    "summary": "Users, ACL rules and the default decision",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "users": {
           "type": "array",
           "items": {
            "$ref": "#/components/schemas/UserSummary"
           }
          },
          "rules": {
           "type": "array",
           "items": {
            "$ref": "#/components/schemas/AclRule"
           }
          },
          "default": {
           "$ref": "#/components/schemas/Permission"
          }
         }
        }
       }
      }
     },
     "404": {
      "$ref": "#/components/responses/Error"
     }
    }
   }
  },
  "/api/acl/rules": {
   "post": {
    "tags": [
     "Access"
    ],
    "summary": "Add an ACL rule",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "id": {
           "type": "string"
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "allOf": [
         {
          "$ref": "#/components/schemas/AclRule"
         },
         {
          "type": "object",
          "properties": {
           "position": {
            "type": "integer",
            "description": "Insert at this index (default: end)"
           }
          }
         }
        ]
       }
      }
     }
    }
   }
  },
  "/api/acl/rules/{id}": {
   "delete": {
    "tags": [
     "Access"
    ],
    "summary": "Delete an ACL rule",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "removed": {
           "type": "boolean"
          }
         }
        }
       }
      }
     },
     "404": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "parameters": [
     {
      "name": "id",
      "in": "path",
      "required": true,
      "description": "Rule id",
      "schema": {
       "type": "string"
      }
     }
    ]
   }
  },
  "/api/auth/users": {
   "get": {
    "tags": [
     "Access"
    ],
    "summary": "MQTT users",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "items": {
           "type": "array",
           "items": {
            "$ref": "#/components/schemas/UserSummary"
           }
          },
          "default": {
           "$ref": "#/components/schemas/Permission"
          }
         }
        }
       }
      }
     },
     "404": {
      "$ref": "#/components/responses/Error"
     }
    }
   },
   "post": {
    "tags": [
     "Access"
    ],
    "summary": "Add a user or change a password",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "saved": {
           "type": "string"
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "type": "object",
        "properties": {
         "username": {
          "type": "string"
         },
         "password": {
          "type": "string",
          "minLength": 8
         },
         "superuser": {
          "type": "boolean"
         }
        },
        "required": [
         "username",
         "password"
        ]
       }
      }
     }
    }
   }
  },
  "/api/auth/users/{username}": {
   "patch": {
    "tags": [
     "Access"
    ],
    "summary": "Make a user superuser or not",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "superuser": {
           "type": "boolean"
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     },
     "404": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "parameters": [
     {
      "name": "username",
      "in": "path",
      "required": true,
      "description": "",
      "schema": {
       "type": "string"
      }
     }
    ],
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "type": "object",
        "properties": {
         "superuser": {
          "type": "boolean"
         }
        },
        "required": [
         "superuser"
        ]
       }
      }
     }
    }
   },
   "delete": {
    "tags": [
     "Access"
    ],
    "summary": "Delete a user (disconnects its clients)",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "removed": {
           "type": "boolean"
          }
         }
        }
       }
      }
     },
     "404": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "parameters": [
     {
      "name": "username",
      "in": "path",
      "required": true,
      "description": "",
      "schema": {
       "type": "string"
      }
     }
    ]
   }
  },
  "/api/listeners": {
   "get": {
    "tags": [
     "Listeners"
    ],
    "summary": "Listeners: running ones and saved definitions",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Listeners"
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    }
   },
   "post": {
    "tags": [
     "Listeners"
    ],
    "summary": "Add a listener (starts it unless `enabled = false`)",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "address": {
           "type": [
            "string",
            "null"
           ]
          },
          "running": {
           "type": "boolean"
          },
          "saved": {
           "type": "boolean"
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "$ref": "#/components/schemas/ListenerSpec"
       }
      }
     }
    }
   }
  },
  "/api/listeners/{name}": {
   "put": {
    "tags": [
     "Listeners"
    ],
    "summary": "Replace a listener's settings",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "address": {
           "type": [
            "string",
            "null"
           ]
          },
          "running": {
           "type": "boolean"
          },
          "saved": {
           "type": "boolean"
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Open connections stay up. If the new settings fail, the old listener is restored.\n\nAdmin role.",
    "parameters": [
     {
      "name": "name",
      "in": "path",
      "required": true,
      "description": "",
      "schema": {
       "type": "string"
      }
     }
    ],
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "$ref": "#/components/schemas/ListenerSpec"
       }
      }
     }
    }
   },
   "delete": {
    "tags": [
     "Listeners"
    ],
    "summary": "Delete a listener",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "removed": {
           "type": "boolean"
          }
         }
        }
       }
      }
     },
     "404": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "parameters": [
     {
      "name": "name",
      "in": "path",
      "required": true,
      "description": "",
      "schema": {
       "type": "string"
      }
     },
     {
      "name": "disconnect",
      "in": "query",
      "required": false,
      "description": "`1` to also disconnect its clients",
      "schema": {
       "type": "string"
      }
     }
    ]
   }
  },
  "/api/listeners/{name}/enable": {
   "post": {
    "tags": [
     "Listeners"
    ],
    "summary": "Start a disabled listener",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "enabled": {
           "type": "boolean"
          },
          "address": {
           "type": [
            "string",
            "null"
           ]
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "parameters": [
     {
      "name": "name",
      "in": "path",
      "required": true,
      "description": "",
      "schema": {
       "type": "string"
      }
     }
    ]
   }
  },
  "/api/listeners/{name}/disable": {
   "post": {
    "tags": [
     "Listeners"
    ],
    "summary": "Stop a listener but keep it defined",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "enabled": {
           "type": "boolean"
          },
          "address": {
           "type": [
            "string",
            "null"
           ]
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "parameters": [
     {
      "name": "name",
      "in": "path",
      "required": true,
      "description": "",
      "schema": {
       "type": "string"
      }
     },
     {
      "name": "disconnect",
      "in": "query",
      "required": false,
      "description": "`1` to also disconnect its clients",
      "schema": {
       "type": "string"
      }
     }
    ]
   }
  },
  "/api/cluster": {
   "get": {
    "tags": [
     "Cluster"
    ],
    "summary": "Cluster links and settings",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Cluster"
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    }
   },
   "put": {
    "tags": [
     "Cluster"
    ],
    "summary": "Save cluster settings for the next start",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "saved": {
           "type": "boolean"
          },
          "restart_required": {
           "type": "boolean"
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "An empty `secret` keeps the current one; omitted `peers` keep the current list. `{\"enabled\": false}` turns clustering off at the next start.\n\nAdmin role.",
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "oneOf": [
         {
          "$ref": "#/components/schemas/ClusterSpec"
         },
         {
          "type": "object",
          "properties": {
           "enabled": {
            "const": false
           }
          },
          "required": [
           "enabled"
          ]
         }
        ]
       }
      }
     }
    }
   }
  },
  "/api/cluster/peers": {
   "post": {
    "tags": [
     "Cluster"
    ],
    "summary": "Add a peer (connects now)",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "added": {
           "type": "boolean"
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "type": "object",
        "properties": {
         "address": {
          "type": "string"
         }
        },
        "required": [
         "address"
        ]
       }
      }
     }
    }
   },
   "delete": {
    "tags": [
     "Cluster"
    ],
    "summary": "Remove a peer",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "removed": {
           "type": "boolean"
          }
         }
        }
       }
      }
     },
     "404": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "parameters": [
     {
      "name": "address",
      "in": "query",
      "required": true,
      "description": "host:port",
      "schema": {
       "type": "string"
      }
     }
    ]
   }
  },
  "/api/rules": {
   "get": {
    "tags": [
     "Rule engine"
    ],
    "summary": "Rules with their counters",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "items": {
           "type": "array",
           "items": {
            "$ref": "#/components/schemas/RuleView"
           }
          },
          "queue_dropped": {
           "type": "integer",
           "description": "Events lost because `rule_queue` was full."
          },
          "saved_to": {
           "type": [
            "string",
            "null"
           ]
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    }
   },
   "post": {
    "tags": [
     "Rule engine"
    ],
    "summary": "Add a rule",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Ok"
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "$ref": "#/components/schemas/RuleConfig"
       }
      }
     }
    }
   }
  },
  "/api/rules/test": {
   "post": {
    "tags": [
     "Rule engine"
    ],
    "summary": "Dry-run SQL and action templates on one message",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/RuleTestResult"
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Nothing is published or sent. Viewers may call it.",
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "$ref": "#/components/schemas/RuleTest"
       }
      }
     }
    }
   }
  },
  "/api/rules/{name}": {
   "put": {
    "tags": [
     "Rule engine"
    ],
    "summary": "Replace a rule",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Ok"
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "parameters": [
     {
      "name": "name",
      "in": "path",
      "required": true,
      "description": "",
      "schema": {
       "type": "string"
      }
     }
    ],
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "$ref": "#/components/schemas/RuleConfig"
       }
      }
     }
    }
   },
   "delete": {
    "tags": [
     "Rule engine"
    ],
    "summary": "Delete a rule",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Ok"
        }
       }
      }
     },
     "404": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "parameters": [
     {
      "name": "name",
      "in": "path",
      "required": true,
      "description": "",
      "schema": {
       "type": "string"
      }
     }
    ]
   }
  },
  "/api/rules/{name}/enable": {
   "post": {
    "tags": [
     "Rule engine"
    ],
    "summary": "Enable a rule",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Ok"
        }
       }
      }
     },
     "404": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "parameters": [
     {
      "name": "name",
      "in": "path",
      "required": true,
      "description": "",
      "schema": {
       "type": "string"
      }
     }
    ]
   }
  },
  "/api/rules/{name}/disable": {
   "post": {
    "tags": [
     "Rule engine"
    ],
    "summary": "Disable a rule",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Ok"
        }
       }
      }
     },
     "404": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "parameters": [
     {
      "name": "name",
      "in": "path",
      "required": true,
      "description": "",
      "schema": {
       "type": "string"
      }
     }
    ]
   }
  },
  "/api/rules/{name}/reset": {
   "post": {
    "tags": [
     "Rule engine"
    ],
    "summary": "Zero a rule's counters",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Ok"
        }
       }
      }
     },
     "404": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "parameters": [
     {
      "name": "name",
      "in": "path",
      "required": true,
      "description": "",
      "schema": {
       "type": "string"
      }
     }
    ]
   }
  },
  "/api/connectors": {
   "get": {
    "tags": [
     "Rule engine"
    ],
    "summary": "Connectors with their counters",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "items": {
           "type": "array",
           "items": {
            "$ref": "#/components/schemas/ConnectorView"
           }
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    }
   },
   "post": {
    "tags": [
     "Rule engine"
    ],
    "summary": "Add a connector (starts it)",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Ok"
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "$ref": "#/components/schemas/ConnectorConfig"
       }
      }
     }
    }
   }
  },
  "/api/connectors/{name}": {
   "put": {
    "tags": [
     "Rule engine"
    ],
    "summary": "Replace a connector (rules switch over)",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Ok"
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "parameters": [
     {
      "name": "name",
      "in": "path",
      "required": true,
      "description": "",
      "schema": {
       "type": "string"
      }
     }
    ],
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "$ref": "#/components/schemas/ConnectorConfig"
       }
      }
     }
    }
   },
   "delete": {
    "tags": [
     "Rule engine"
    ],
    "summary": "Delete a connector no rule uses",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Ok"
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "parameters": [
     {
      "name": "name",
      "in": "path",
      "required": true,
      "description": "",
      "schema": {
       "type": "string"
      }
     }
    ]
   }
  },
  "/api/settings": {
   "get": {
    "tags": [
     "Settings"
    ],
    "summary": "MQTT settings (current and defaults)",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Settings"
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    }
   },
   "put": {
    "tags": [
     "Settings"
    ],
    "summary": "Change MQTT settings",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Ok"
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "New connections and sessions use them at once; connected clients keep theirs. Saved to `runtime.json`, which then overrides `[broker]` and `[protection]`.\n\nAdmin role.",
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "$ref": "#/components/schemas/MqttSettings"
       }
      }
     }
    }
   }
  },
  "/api/logs": {
   "get": {
    "tags": [
     "Settings"
    ],
    "summary": "Recent log lines and the log filter",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "filter": {
           "type": "string"
          },
          "file": {
           "type": [
            "string",
            "null"
           ]
          },
          "lines": {
           "type": "array",
           "items": {
            "$ref": "#/components/schemas/LogLine"
           }
          }
         }
        }
       }
      }
     },
     "404": {
      "$ref": "#/components/responses/Error"
     }
    },
    "parameters": [
     {
      "name": "limit",
      "in": "query",
      "required": false,
      "description": "At most 5000",
      "schema": {
       "type": "integer"
      }
     },
     {
      "name": "level",
      "in": "query",
      "required": false,
      "description": "Lowest level shown: error, warn, info, debug, trace",
      "schema": {
       "type": "string"
      }
     },
     {
      "name": "q",
      "in": "query",
      "required": false,
      "description": "Text to search for",
      "schema": {
       "type": "string"
      }
     }
    ]
   }
  },
  "/api/logs/download": {
   "get": {
    "tags": [
     "Settings"
    ],
    "summary": "Recent log lines as a text file",
    "responses": {
     "200": {
      "description": "text/plain",
      "content": {
       "text/plain": {
        "schema": {
         "type": "string"
        }
       }
      }
     },
     "404": {
      "$ref": "#/components/responses/Error"
     }
    }
   }
  },
  "/api/logs/settings": {
   "put": {
    "tags": [
     "Settings"
    ],
    "summary": "Change the log filter (live)",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "filter": {
           "type": "string"
          },
          "saved": {
           "type": "boolean"
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "type": "object",
        "properties": {
         "filter": {
          "type": "string",
          "description": "e.g. `info` or `info,indimq::conn=debug`"
         }
        },
        "required": [
         "filter"
        ]
       }
      }
     }
    }
   }
  },
  "/api/me/password": {
   "put": {
    "tags": [
     "Session"
    ],
    "summary": "Change your own password",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Ok"
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     },
     "403": {
      "$ref": "#/components/responses/Error"
     }
    },
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "type": "object",
        "properties": {
         "current": {
          "type": "string"
         },
         "new": {
          "type": "string",
          "minLength": 10
         }
        },
        "required": [
         "current",
         "new"
        ]
       }
      }
     }
    }
   }
  },
  "/api/dashboard/users": {
   "get": {
    "tags": [
     "Settings"
    ],
    "summary": "Dashboard logins and API tokens",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "properties": {
          "items": {
           "type": "array",
           "items": {
            "$ref": "#/components/schemas/DashboardLogin"
           }
          },
          "tokens": {
           "type": "array",
           "items": {
            "type": "object",
            "properties": {
             "name": {
              "type": "string"
             },
             "role": {
              "type": "string"
             }
            }
           }
          },
          "saved_to": {
           "type": [
            "string",
            "null"
           ]
          }
         }
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    }
   },
   "post": {
    "tags": [
     "Settings"
    ],
    "summary": "Add a dashboard login",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Ok"
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "type": "object",
        "properties": {
         "username": {
          "type": "string"
         },
         "password": {
          "type": "string",
          "minLength": 10
         },
         "role": {
          "enum": [
           "admin",
           "viewer"
          ]
         }
        },
        "required": [
         "username",
         "password"
        ]
       }
      }
     }
    }
   }
  },
  "/api/dashboard/users/{username}": {
   "patch": {
    "tags": [
     "Settings"
    ],
    "summary": "Change a login's role or password (ends its sessions)",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Ok"
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     },
     "404": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "parameters": [
     {
      "name": "username",
      "in": "path",
      "required": true,
      "description": "",
      "schema": {
       "type": "string"
      }
     }
    ],
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "type": "object",
        "properties": {
         "role": {
          "enum": [
           "admin",
           "viewer"
          ]
         },
         "password": {
          "type": "string",
          "minLength": 10
         }
        }
       }
      }
     }
    }
   },
   "delete": {
    "tags": [
     "Settings"
    ],
    "summary": "Delete a login",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Ok"
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     },
     "404": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Admin role.",
    "parameters": [
     {
      "name": "username",
      "in": "path",
      "required": true,
      "description": "",
      "schema": {
       "type": "string"
      }
     }
    ]
   }
  },
  "/api/backup": {
   "get": {
    "tags": [
     "Settings"
    ],
    "summary": "Download a backup",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "$ref": "#/components/schemas/Backup"
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Settings, listeners, cluster, rules, connectors, MQTT users and ACL, dashboard logins, bans and retained messages. Contains secrets (hashes, cluster secret, connector passwords): keep it safe.",
    "parameters": [
     {
      "name": "retained",
      "in": "query",
      "required": false,
      "description": "`0` to leave out retained messages",
      "schema": {
       "type": "string"
      }
     }
    ]
   }
  },
  "/api/restore": {
   "post": {
    "tags": [
     "Settings"
    ],
    "summary": "Preview or restore a backup",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "oneOf": [
          {
           "$ref": "#/components/schemas/RestorePlan"
          },
          {
           "type": "object",
           "properties": {
            "restored": {
             "type": "array",
             "items": {
              "type": "string"
             }
            },
            "plan": {
             "$ref": "#/components/schemas/RestorePlan"
            }
           }
          }
         ]
        }
       }
      }
     },
     "400": {
      "$ref": "#/components/responses/Error"
     }
    },
    "description": "Listeners and cluster are saved for the next restart; everything else applies at once.\n\nAdmin role.",
    "parameters": [
     {
      "name": "dry_run",
      "in": "query",
      "required": false,
      "description": "`1` to only preview",
      "schema": {
       "type": "string"
      }
     },
     {
      "name": "sections",
      "in": "query",
      "required": false,
      "description": "Comma-separated section ids to restore (default: all available)",
      "schema": {
       "type": "string"
      }
     }
    ],
    "requestBody": {
     "required": true,
     "content": {
      "application/json": {
       "schema": {
        "$ref": "#/components/schemas/Backup"
       }
      }
     }
    }
   }
  },
  "/api/sparkplug": {
   "get": {
    "tags": [
     "Sparkplug"
    ],
    "summary": "Edge nodes and devices by `group/edge`",
    "responses": {
     "200": {
      "description": "OK",
      "content": {
       "application/json": {
        "schema": {
         "type": "object",
         "additionalProperties": {
          "type": "object"
         }
        }
       }
      }
     },
     "404": {
      "$ref": "#/components/responses/Error"
     }
    }
   }
  }
 },
 "components": {
  "securitySchemes": {
   "bearer": {
    "type": "http",
    "scheme": "bearer",
    "description": "An API token from `[[dashboard.api_tokens]]`."
   },
   "cookie": {
    "type": "apiKey",
    "in": "cookie",
    "name": "indimq_sid",
    "description": "Set by `POST /api/login`."
   }
  },
  "responses": {
   "Error": {
    "description": "Error",
    "content": {
     "application/json": {
      "schema": {
       "$ref": "#/components/schemas/Error"
      }
     }
    }
   }
  },
  "schemas": {
   "AclAction": {
    "description": "What an ACL rule covers.",
    "type": "string",
    "enum": [
     "publish",
     "subscribe",
     "all"
    ]
   },
   "AclRule": {
    "description": "An ACL rule (`[[auth.acl]]`).",
    "type": "object",
    "properties": {
     "id": {
      "description": "Stable id for the admin API (assigned if omitted).",
      "type": [
       "string",
       "null"
      ]
     },
     "permission": {
      "description": "`allow` or `deny`.",
      "$ref": "#/components/schemas/Permission"
     },
     "action": {
      "description": "`publish`, `subscribe` or `all`.",
      "$ref": "#/components/schemas/AclAction"
     },
     "topic": {
      "description": "Topic filter; `%u` and `%c` stand for the client's username and client id.",
      "type": "string"
     },
     "username": {
      "description": "Only applies to this username.",
      "type": [
       "string",
       "null"
      ]
     },
     "clientid": {
      "description": "Only applies to this client id.",
      "type": [
       "string",
       "null"
      ]
     },
     "listener": {
      "description": "Only applies to clients on this listener.",
      "type": [
       "string",
       "null"
      ]
     }
    },
    "additionalProperties": false,
    "required": [
     "permission",
     "action",
     "topic"
    ]
   },
   "ActionConfig": {
    "description": "What a rule does with its output, chosen with `type`.",
    "oneOf": [
     {
      "description": "`type = \"republish\"`: publish the rule output back into the broker.",
      "type": "object",
      "properties": {
       "type": {
        "type": "string",
        "const": "republish"
       },
       "topic": {
        "description": "Topic template, e.g. `alerts/${clientid}/${t}`.",
        "type": "string"
       },
       "qos": {
        "description": "QoS of the published message.",
        "type": "integer",
        "format": "uint8",
        "minimum": 0,
        "maximum": 255,
        "default": 0
       },
       "retain": {
        "description": "Publish as retained.",
        "type": "boolean",
        "default": false
       }
      },
      "required": [
       "type",
       "topic"
      ]
     },
     {
      "description": "`type = \"connector\"`: send the rule output to a named connector.",
      "type": "object",
      "properties": {
       "type": {
        "type": "string",
        "const": "connector"
       },
       "name": {
        "description": "The connector's `name`.",
        "type": "string"
       },
       "topic": {
        "description": "Topic template; defaults to the source topic.",
        "type": [
         "string",
         "null"
        ],
        "default": null
       }
      },
      "required": [
       "type",
       "name"
      ]
     }
    ]
   },
   "ApiConfig": {
    "description": "The `[api]` section: the REST API on its own port, without the web console.\nFor automation (scripts, Ansible, Terraform, monitoring) on nodes where the\ndashboard is off. Clients send `Authorization: Bearer <token>`, or HTTP Basic\nwith the token name as user and the token as password.",
    "type": "object",
    "properties": {
     "bind": {
      "description": "Address and port of the API. Use HTTPS (`cert`, `key`) off localhost.",
      "type": "string",
      "default": "127.0.0.1:18084"
     },
     "tokens": {
      "description": "API tokens (`[[api.tokens]]`); at least one is required.",
      "type": "array",
      "items": {
       "$ref": "#/components/schemas/ApiToken"
      }
     },
     "cert": {
      "description": "HTTPS certificate chain (PEM).",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "key": {
      "description": "Private key (PEM) for `cert`.",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "client_ca": {
      "description": "Also require client certificates signed by this CA (mutual TLS).",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "sample_secs": {
      "description": "Seconds between metric samples for `/api/metrics`.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 10
     },
     "max_sample_messages": {
      "description": "Most messages one live sample (`/api/live`) may collect.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 200
     },
     "max_sample_ms": {
      "description": "Longest a live sample may run, in milliseconds.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 15000
     },
     "max_payload_bytes": {
      "description": "Payload bytes returned per message; longer payloads are truncated.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 4096
     }
    },
    "additionalProperties": false
   },
   "ApiToken": {
    "description": "A token for scripts (`[[dashboard.api_tokens]]`, `[[api.tokens]]`), sent as\n`Authorization: Bearer <token>`. Give `token_sha256` (preferred) or `token`.",
    "type": "object",
    "properties": {
     "name": {
      "description": "Label shown in logs.",
      "type": "string"
     },
     "token_sha256": {
      "description": "SHA-256 of the token in hex, from `indimqd --new-token` or `indimqd --token-hash <token>`.\nThe config then holds no usable secret.",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "token": {
      "description": "The token itself, at least 24 characters (prefer `token_sha256`).",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "role": {
      "description": "`admin` or `viewer`.",
      "$ref": "#/components/schemas/Role",
      "default": "viewer"
     }
    },
    "additionalProperties": false,
    "required": [
     "name"
    ]
   },
   "AuthConfig": {
    "description": "The `[auth]` section: users, SCRAM-SHA-256 and ACL rules.",
    "type": "object",
    "properties": {
     "users": {
      "description": "MQTT users (`[[auth.users]]`).",
      "type": "array",
      "items": {
       "$ref": "#/components/schemas/User"
      },
      "default": []
     },
     "acl": {
      "description": "ACL rules (`[[auth.acl]]`), checked in order; the first match decides.",
      "type": "array",
      "items": {
       "$ref": "#/components/schemas/AclRule"
      },
      "default": []
     },
     "acl_default": {
      "description": "Decision when no ACL rule matches.",
      "$ref": "#/components/schemas/Permission",
      "default": "allow"
     },
     "acl_file": {
      "description": "File with users and ACL rules (TOML: `acl_default`, `users`, `acl`),\nloaded at start if present and reloaded when it changes or on SIGHUP.",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "persist": {
      "description": "Write changes from the dashboard and the `$admin` API back to `acl_file`.",
      "type": "boolean",
      "default": false
     },
     "watch_secs": {
      "description": "Check `acl_file` for changes every N seconds (0 = only on SIGHUP).",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 5
     },
     "scram_iterations": {
      "description": "PBKDF2 iterations for new SCRAM-SHA-256 credentials (at least 4096).",
      "type": "integer",
      "format": "uint32",
      "minimum": 0,
      "default": 4096
     },
     "enhanced_auth": {
      "description": "Offer MQTT 5 enhanced authentication with SCRAM-SHA-256.",
      "type": "boolean",
      "default": true
     }
    },
    "additionalProperties": false
   },
   "AuthFailures": {
    "description": "Failed-login protection.",
    "type": "object",
    "properties": {
     "enabled": {
      "description": "Ban IPs after repeated failed logins.",
      "type": "boolean"
     },
     "window_secs": {
      "description": "Counting window, seconds.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0
     },
     "max_failures": {
      "description": "Failed logins allowed in the window.",
      "type": "integer",
      "format": "uint32",
      "minimum": 0
     },
     "ban_secs": {
      "description": "Ban length, seconds.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0
     }
    },
    "additionalProperties": false,
    "required": [
     "enabled",
     "window_secs",
     "max_failures",
     "ban_secs"
    ]
   },
   "AuthFailuresSection": {
    "description": "`[protection.auth_failures]`: ban a source IP after `max_failures` failed\nlogins within `window_secs`.",
    "type": "object",
    "properties": {
     "window_secs": {
      "description": "Counting window in seconds.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 60
     },
     "max_failures": {
      "description": "Failed logins allowed in the window.",
      "type": "integer",
      "format": "uint32",
      "minimum": 0,
      "default": 10
     },
     "ban_secs": {
      "description": "Ban length in seconds.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 600
     }
    },
    "additionalProperties": false
   },
   "AutoSubscribeSection": {
    "description": "A subscription added for every client at connect (`[[auto_subscribe]]`).\n`{client_id}` and `{username}` in `topic` are expanded.",
    "type": "object",
    "properties": {
     "topic": {
      "description": "Topic filter, e.g. `devices/{client_id}/cmd`.",
      "type": "string"
     },
     "qos": {
      "description": "QoS of the subscription.",
      "type": "integer",
      "format": "uint8",
      "minimum": 0,
      "maximum": 255,
      "default": 0
     },
     "no_local": {
      "description": "MQTT 5 No Local: do not receive own messages.",
      "type": "boolean",
      "default": false
     },
     "retain_as_published": {
      "description": "MQTT 5 Retain As Published.",
      "type": "boolean",
      "default": false
     },
     "retain_handling": {
      "description": "MQTT 5 Retain Handling (0 = send retained, 1 = only for new subscriptions, 2 = never).",
      "type": "integer",
      "format": "uint8",
      "minimum": 0,
      "maximum": 255,
      "default": 0
     }
    },
    "additionalProperties": false,
    "required": [
     "topic"
    ]
   },
   "Backup": {
    "type": "object",
    "properties": {
     "format": {
      "const": "indimq-backup"
     },
     "version": {
      "type": "integer"
     },
     "created_at": {
      "type": "string"
     },
     "broker_version": {
      "type": "string"
     },
     "node": {
      "type": [
       "string",
       "null"
      ]
     },
     "runtime": {
      "type": "object",
      "description": "Listeners, cluster (with secret), rules, connectors, settings, dashboard logins (hashes), log filter."
     },
     "auth": {
      "description": "MQTT users (hashes) and ACL rules, or null.",
      "type": [
       "object",
       "null"
      ]
     },
     "bans": {
      "type": "array",
      "items": {
       "type": "object",
       "properties": {
        "kind": {
         "type": "string"
        },
        "value": {
         "type": "string"
        },
        "reason": {
         "type": "string"
        },
        "seconds": {
         "type": [
          "integer",
          "null"
         ]
        }
       }
      }
     },
     "retained": {
      "type": "array",
      "items": {
       "type": "object",
       "properties": {
        "topic": {
         "type": "string"
        },
        "qos": {
         "type": "integer"
        },
        "payload": {
         "type": "string",
         "description": "base64"
        }
       }
      }
     },
     "retained_included": {
      "type": "boolean"
     }
    },
    "required": [
     "format",
     "runtime"
    ]
   },
   "Ban": {
    "type": "object",
    "properties": {
     "target": {
      "type": "string"
     },
     "reason": {
      "type": "string"
     },
     "seconds_left": {
      "type": [
       "integer",
       "null"
      ]
     }
    }
   },
   "BrokerSection": {
    "description": "The `[broker]` section.",
    "type": "object",
    "properties": {
     "workers": {
      "description": "Worker threads: 0 = one per core, 1 = single-threaded (small gateways).",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 0
     },
     "log": {
      "description": "Log level (`error`, `warn`, `info`, `debug`, `trace`) or a filter such as\n`indimq=debug`. `RUST_LOG` overrides it.",
      "type": "string",
      "default": "info"
     },
     "max_packet_size": {
      "description": "Largest MQTT packet accepted, in bytes.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 1048576
     },
     "max_inflight": {
      "description": "Unacknowledged outbound QoS 1/2 messages per client (also capped by an\nMQTT 5 client's Receive Maximum).",
      "type": "integer",
      "format": "uint16",
      "minimum": 0,
      "maximum": 65535,
      "default": 64
     },
     "receive_maximum": {
      "description": "Inbound QoS 1/2 window advertised to MQTT 5 clients.",
      "type": "integer",
      "format": "uint16",
      "minimum": 0,
      "maximum": 65535,
      "default": 1024
     },
     "topic_alias_maximum": {
      "description": "Topic aliases accepted from MQTT 5 clients (0 = none).",
      "type": "integer",
      "format": "uint16",
      "minimum": 0,
      "maximum": 65535,
      "default": 64
     },
     "max_queued": {
      "description": "Messages queued per session before new ones are dropped.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 10000
     },
     "max_connections": {
      "description": "Connections accepted at once, over all listeners.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 100000
     },
     "allow_anonymous": {
      "description": "Let clients connect without a username. With `[auth]`, anonymous\nclients are still subject to ACL rules.",
      "type": "boolean",
      "default": true
     },
     "session_expiry_secs": {
      "description": "Session lifetime in seconds for MQTT 3.1.1 clients with clean_session = false.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 7200
     },
     "max_session_expiry_secs": {
      "description": "Upper bound in seconds for the MQTT 5 Session Expiry Interval.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 604800
     },
     "max_keep_alive": {
      "description": "Cap on the keepalive clients may ask for, in seconds (0 = accept any).",
      "type": "integer",
      "format": "uint16",
      "minimum": 0,
      "maximum": 65535,
      "default": 0
     },
     "sys_interval_secs": {
      "description": "Seconds between `$SYS/broker/...` updates (0 = no `$SYS` topics).",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 10
     },
     "rule_queue": {
      "description": "Messages buffered for the rule engine before new ones are dropped.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 65536
     },
     "max_topic_levels": {
      "description": "Most levels in a topic name or filter.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 128
     },
     "max_retained": {
      "description": "Retained messages stored; further new retained topics are not kept.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 1000000
     },
     "max_subscriptions_per_client": {
      "description": "Subscriptions per client.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 10000
     },
     "max_sessions": {
      "description": "Sessions (connected and persisted); new sessions beyond this are refused.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 1000000
     },
     "allow_dollar_publish": {
      "description": "Let clients publish to `$`-prefixed topics (`$SYS`, `$sparkplug`, ...).",
      "type": "boolean",
      "default": false
     },
     "response_information": {
      "description": "MQTT 5 Response Information for clients that ask for it, e.g.\n`responses/{client_id}`; `{client_id}` and `{username}` are expanded.",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "log_file": {
      "description": "Also write logs to this file (rotated); stderr logging stays on.",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "log_rotation": {
      "description": "`daily`, `hourly` or `never`.",
      "type": "string",
      "default": "daily",
      "enum": [
       "daily",
       "hourly",
       "never"
      ]
     },
     "log_max_files": {
      "description": "Rotated log files to keep.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 7
     },
     "max_client_id_len": {
      "description": "Longest client id accepted (MQTT requires at least 23).",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 65535
     },
     "max_qos": {
      "description": "Highest QoS accepted for publishes and granted to subscriptions (0, 1 or 2).",
      "type": "integer",
      "format": "uint8",
      "minimum": 0,
      "maximum": 255,
      "default": 2
     },
     "retain_available": {
      "description": "Retained messages are supported (MQTT 5 Retain Available).",
      "type": "boolean",
      "default": true
     },
     "wildcard_subscription": {
      "description": "Wildcard (`+`, `#`) subscriptions are allowed.",
      "type": "boolean",
      "default": true
     },
     "shared_subscription": {
      "description": "Shared subscriptions (`$share/<group>/...`) are allowed.",
      "type": "boolean",
      "default": true
     },
     "idle_timeout_secs": {
      "description": "Seconds a new connection may take to send CONNECT (and finish TLS / WebSocket / PROXY).",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 10
     },
     "keep_alive_multiplier": {
      "description": "A client is disconnected after keepalive × this without a packet (MQTT says 1.5).",
      "type": "number",
      "format": "float",
      "default": 1.5
     },
     "queue_qos0": {
      "description": "Queue QoS 0 messages for offline persistent sessions too.",
      "type": "boolean",
      "default": false
     },
     "max_queued_bytes": {
      "description": "Payload bytes queued per session before new messages are dropped (0 = no limit).",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 0
     },
     "max_retained_payload": {
      "description": "Retained messages with a larger payload are delivered but not stored (0 = no limit).",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 0
     },
     "runtime_file": {
      "description": "Where dashboard edits are saved: MQTT settings, listeners, cluster,\nrules and connectors, dashboard logins and the log filter. At start its\nvalues replace the matching parts of this file (`[[listeners]]`,\n`[cluster]`, `[[rules]]`, `[[connectors]]`, `[[dashboard.users]]` and the\n`[broker]`/`[protection]` keys the dashboard edits).\nDefault: `runtime.json` next to the `[persistence]` path.",
      "type": [
       "string",
       "null"
      ],
      "default": null
     }
    },
    "additionalProperties": false
   },
   "Client": {
    "type": "object",
    "properties": {
     "client_id": {
      "type": "string"
     },
     "username": {
      "type": [
       "string",
       "null"
      ]
     },
     "connected": {
      "type": "boolean"
     },
     "protocol": {
      "type": "integer",
      "description": "3, 4 (3.1.1) or 5"
     },
     "listener": {
      "type": [
       "string",
       "null"
      ]
     },
     "peer": {
      "type": [
       "string",
       "null"
      ]
     },
     "subscriptions": {
      "type": "array",
      "items": {
       "type": "string"
      }
     },
     "subscriptions_count": {
      "type": "integer"
     },
     "queued": {
      "type": "integer"
     },
     "session_expiry": {
      "type": [
       "integer",
       "null"
      ],
      "description": "Seconds; null = never"
     },
     "keep_alive": {
      "type": "integer"
     },
     "clean_start": {
      "type": "boolean"
     },
     "msgs_in": {
      "type": "integer"
     },
     "msgs_out": {
      "type": "integer"
     },
     "bytes_in": {
      "type": "integer"
     },
     "bytes_out": {
      "type": "integer"
     },
     "dropped": {
      "type": "integer"
     },
     "created_at": {
      "type": [
       "integer",
       "null"
      ]
     },
     "connected_at": {
      "type": [
       "integer",
       "null"
      ]
     },
     "disconnected_at": {
      "type": [
       "integer",
       "null"
      ]
     },
     "inflight": {
      "type": "integer"
     },
     "inflight_max": {
      "type": "integer"
     },
     "pending": {
      "type": "integer"
     },
     "max_queued": {
      "type": "integer"
     },
     "awaiting_rel": {
      "type": "integer"
     },
     "receive_maximum": {
      "type": "integer"
     }
    }
   },
   "ClientDetail": {
    "allOf": [
     {
      "$ref": "#/components/schemas/Client"
     },
     {
      "type": "object",
      "properties": {
       "subscription_details": {
        "type": "array",
        "items": {
         "$ref": "#/components/schemas/Subscription"
        }
       },
       "now": {
        "type": "integer"
       }
      }
     }
    ]
   },
   "Cluster": {
    "allOf": [
     {
      "$ref": "#/components/schemas/ClusterLive"
     },
     {
      "type": "object",
      "properties": {
       "running": {
        "type": "boolean"
       },
       "editable": {
        "type": "boolean"
       },
       "settings": {
        "description": "Saved settings; `secret` is masked.",
        "oneOf": [
         {
          "$ref": "#/components/schemas/ClusterSpec"
         },
         {
          "type": "null"
         }
        ]
       },
       "running_settings": {
        "oneOf": [
         {
          "$ref": "#/components/schemas/ClusterSpec"
         },
         {
          "type": "null"
         }
        ]
       },
       "restart_required": {
        "type": "boolean"
       },
       "saved_to": {
        "type": [
         "string",
         "null"
        ]
       }
      }
     }
    ]
   },
   "ClusterLive": {
    "type": "object",
    "properties": {
     "node": {
      "type": [
       "string",
       "null"
      ]
     },
     "peers": {
      "type": "array",
      "items": {
       "$ref": "#/components/schemas/Peer"
      }
     }
    }
   },
   "ClusterSpec": {
    "description": "The `[cluster]` section.",
    "type": "object",
    "properties": {
     "node_name": {
      "description": "This node's name; unique within the cluster.",
      "type": "string"
     },
     "bind": {
      "description": "Address and port for links from other nodes, e.g. `0.0.0.0:7883`.",
      "type": "string"
     },
     "peers": {
      "description": "Other nodes, as `host:port` of their cluster `bind`.",
      "type": "array",
      "items": {
       "type": "string"
      },
      "default": []
     },
     "secret": {
      "description": "Shared secret, the same on every node (at least 16 characters).",
      "type": "string"
     },
     "buffer": {
      "description": "Messages queued per peer while its link is down; older ones are dropped.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 100000
     },
     "reconnect_secs": {
      "description": "Seconds between reconnect attempts to a peer.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 2
     },
     "cert": {
      "description": "This node's certificate (PEM) for mutual TLS between nodes. Strongly advised\nunless the network is trusted.",
      "type": [
       "string",
       "null"
      ]
     },
     "key": {
      "description": "Private key (PEM) for `cert`.",
      "type": [
       "string",
       "null"
      ]
     },
     "ca": {
      "description": "Cluster CA (PEM); peers must present a certificate signed by it.",
      "type": [
       "string",
       "null"
      ]
     },
     "server_name": {
      "description": "Name in the node certificates' subject alternative names (all nodes share it).",
      "type": "string",
      "default": "indimq-cluster"
     }
    },
    "additionalProperties": false,
    "required": [
     "node_name",
     "bind",
     "secret"
    ]
   },
   "ConnectorConfig": {
    "description": "A connector (`[[connectors]]`): where rule outputs go. Rules send to it by `name`.",
    "type": "object",
    "properties": {
     "name": {
      "description": "Name that rule actions refer to (`type = \"connector\"`, `name = \"...\"`).",
      "type": "string"
     },
     "queue": {
      "description": "Messages buffered between the broker and the connector.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 8192
     }
    },
    "required": [
     "name"
    ],
    "oneOf": [
     {
      "description": "`type = \"mqtt\"`: store-and-forward bridge to another MQTT broker.",
      "type": "object",
      "properties": {
       "type": {
        "type": "string",
        "const": "mqtt"
       }
      },
      "$ref": "#/components/schemas/MqttBridgeConfig",
      "required": [
       "type"
      ]
     },
     {
      "description": "`type = \"webhook\"`: HTTP(S) POST per message.",
      "type": "object",
      "properties": {
       "type": {
        "type": "string",
        "const": "webhook"
       }
      },
      "$ref": "#/components/schemas/WebhookConfig",
      "required": [
       "type"
      ]
     },
     {
      "description": "`type = \"file\"`: append one line per message to a file.",
      "type": "object",
      "properties": {
       "type": {
        "type": "string",
        "const": "file"
       }
      },
      "$ref": "#/components/schemas/FileConfig",
      "required": [
       "type"
      ]
     },
     {
      "description": "`type = \"log\"`: write messages to the broker log.",
      "type": "object",
      "properties": {
       "type": {
        "type": "string",
        "const": "log"
       }
      },
      "required": [
       "type"
      ]
     }
    ]
   },
   "ConnectorView": {
    "type": "object",
    "properties": {
     "name": {
      "type": "string"
     },
     "type": {
      "type": [
       "string",
       "null"
      ]
     },
     "config": {
      "description": "Secrets (password, header values) are shown as `********`; send that back to keep them.",
      "oneOf": [
       {
        "$ref": "#/components/schemas/ConnectorConfig"
       },
       {
        "type": "null"
       }
      ]
     },
     "editable": {
      "type": "boolean"
     },
     "sent": {
      "type": "integer"
     },
     "failed": {
      "type": "integer"
     },
     "dropped": {
      "type": "integer"
     },
     "used_by": {
      "type": "array",
      "items": {
       "type": "string"
      }
     }
    }
   },
   "DashboardConfig": {
    "description": "The `[dashboard]` section: the web console and its REST API.",
    "type": "object",
    "properties": {
     "bind": {
      "description": "Address and port of the dashboard. Use HTTPS (`cert`, `key`) off localhost.",
      "type": "string",
      "default": "127.0.0.1:18083"
     },
     "users": {
      "description": "Logins (`[[dashboard.users]]`).",
      "type": "array",
      "items": {
       "$ref": "#/components/schemas/DashboardUser"
      }
     },
     "api_tokens": {
      "description": "Tokens for scripts (`[[dashboard.api_tokens]]`).",
      "type": "array",
      "items": {
       "$ref": "#/components/schemas/ApiToken"
      }
     },
     "cert": {
      "description": "HTTPS certificate chain (PEM).",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "key": {
      "description": "Private key (PEM) for `cert`.",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "client_ca": {
      "description": "Also require client certificates signed by this CA (mutual TLS).",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "session_minutes": {
      "description": "Minutes a login stays valid.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 480
     },
     "sample_secs": {
      "description": "Seconds between metric samples (the finest chart resolution).",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 10
     },
     "history": {
      "description": "Ignored; kept so older configs still load. See `metrics_days`.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 720,
      "deprecated": true
     },
     "metrics_path": {
      "description": "File for the chart history (redb). Unset: kept in memory and lost on\nrestart. `indimqd` uses `metrics.redb` next to the `[persistence]` path.",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "metrics_days": {
      "description": "Days of chart history: every sample for 1 day, one point per minute for\n7 days, one per 5 minutes after that.",
      "type": "integer",
      "format": "uint32",
      "minimum": 0,
      "default": 30
     },
     "max_sample_messages": {
      "description": "Most messages one live sample (message tester) may collect.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 200
     },
     "max_sample_ms": {
      "description": "Longest a live sample may run, in milliseconds.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 15000
     },
     "max_payload_bytes": {
      "description": "Payload bytes shown per message; longer payloads are truncated.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 4096
     }
    },
    "additionalProperties": false
   },
   "DashboardLogin": {
    "type": "object",
    "properties": {
     "username": {
      "type": "string"
     },
     "role": {
      "enum": [
       "admin",
       "viewer"
      ]
     },
     "you": {
      "type": "boolean"
     },
     "from_config": {
      "type": "boolean"
     }
    }
   },
   "DashboardUser": {
    "description": "A dashboard login (`[[dashboard.users]]`). Give `password_hash` or `password`.",
    "type": "object",
    "properties": {
     "username": {
      "description": "Login name.",
      "type": "string"
     },
     "password_hash": {
      "description": "Credential from `indimqd --password-hash '<password>'` (preferred).",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "password": {
      "description": "Plain password (development only; prefer `password_hash`).",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "role": {
      "description": "`admin` or `viewer`.",
      "$ref": "#/components/schemas/Role",
      "default": "viewer"
     }
    },
    "additionalProperties": false,
    "required": [
     "username"
    ]
   },
   "DelayedSection": {
    "description": "The `[delayed]` section.",
    "type": "object",
    "properties": {
     "enabled": {
      "description": "Accept `$delayed/<seconds>/<topic>` publishes.",
      "type": "boolean",
      "default": true
     },
     "max_delay_secs": {
      "description": "Longest delay accepted, in seconds.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 604800
     },
     "max_messages": {
      "description": "Messages waiting at once; further delayed publishes are refused.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 100000
     }
    },
    "additionalProperties": false
   },
   "DropReason": {
    "type": "object",
    "properties": {
     "reason": {
      "enum": [
       "no_subscribers",
       "queue_full",
       "offline",
       "expired",
       "too_large",
       "not_authorized",
       "plugin",
       "cluster_buffer",
       "retained_full"
      ]
     },
     "label": {
      "type": "string"
     },
     "about": {
      "type": "string"
     },
     "fix": {
      "type": "string"
     },
     "total": {
      "type": "integer"
     },
     "rate": {
      "type": "number"
     },
     "counts_as_dropped": {
      "type": "boolean",
      "description": "False only for `no_subscribers`, which is not an error."
     }
    }
   },
   "Drops": {
    "type": "object",
    "properties": {
     "dropped": {
      "type": "integer"
     },
     "msgs_in": {
      "type": "integer"
     },
     "reasons": {
      "type": "array",
      "items": {
       "$ref": "#/components/schemas/DropReason"
      }
     },
     "clients": {
      "type": "array",
      "items": {
       "type": "object",
       "properties": {
        "client_id": {
         "type": "string"
        },
        "username": {
         "type": [
          "string",
          "null"
         ]
        },
        "connected": {
         "type": "boolean"
        },
        "dropped": {
         "type": "integer"
        },
        "pending": {
         "type": "integer"
        },
        "max_queued": {
         "type": "integer"
        },
        "inflight": {
         "type": "integer"
        },
        "inflight_max": {
         "type": "integer"
        }
       }
      }
     },
     "peers": {
      "type": "array",
      "items": {
       "type": "object",
       "properties": {
        "address": {
         "type": "string"
        },
        "node": {
         "type": [
          "string",
          "null"
         ]
        },
        "dropped": {
         "type": "integer"
        },
        "queued": {
         "type": "integer"
        },
        "connected": {
         "type": "boolean"
        }
       }
      }
     }
    }
   },
   "Error": {
    "type": "object",
    "properties": {
     "error": {
      "type": "string"
     }
    },
    "required": [
     "error"
    ],
    "description": "Every error response."
   },
   "FileConfig": {
    "description": "Settings for `type = \"file\"`.",
    "type": "object",
    "properties": {
     "path": {
      "description": "File to append to (created if missing).",
      "type": "string"
     }
    },
    "required": [
     "path"
    ]
   },
   "Flapping": {
    "description": "Flapping detection.",
    "type": "object",
    "properties": {
     "enabled": {
      "description": "Detect flapping clients.",
      "type": "boolean"
     },
     "window_secs": {
      "description": "Counting window, seconds.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0
     },
     "max_connects": {
      "description": "Connections allowed in the window.",
      "type": "integer",
      "format": "uint32",
      "minimum": 0
     },
     "ban_secs": {
      "description": "Ban length, seconds.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0
     }
    },
    "additionalProperties": false,
    "required": [
     "enabled",
     "window_secs",
     "max_connects",
     "ban_secs"
    ]
   },
   "FlappingSection": {
    "description": "`[protection.flapping]`: ban a client id that connects more than\n`max_connects` times within `window_secs`.",
    "type": "object",
    "properties": {
     "window_secs": {
      "description": "Counting window in seconds.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 60
     },
     "max_connects": {
      "description": "Connections allowed in the window.",
      "type": "integer",
      "format": "uint32",
      "minimum": 0,
      "default": 15
     },
     "ban_secs": {
      "description": "Ban length in seconds.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 300
     }
    },
    "additionalProperties": false
   },
   "KeyExchangeOpt": {
    "description": "TLS key exchange.",
    "oneOf": [
     {
      "description": "X25519, P-256 and P-384 elliptic-curve key exchange, as in most TLS today.",
      "type": "string",
      "const": "classic"
     },
     {
      "description": "X25519MLKEM768 first (post-quantum hybrid), the classic groups as a fallback.",
      "type": "string",
      "const": "hybrid"
     },
     {
      "description": "Post-quantum and hybrid groups only, TLS 1.3 only: clients without ML-KEM are refused.",
      "type": "string",
      "const": "pq_only"
     }
    ]
   },
   "ListenerLive": {
    "type": "object",
    "properties": {
     "name": {
      "type": "string"
     },
     "scheme": {
      "type": "string"
     },
     "address": {
      "type": "string"
     },
     "connections": {
      "type": "integer"
     },
     "max_connections": {
      "type": [
       "integer",
       "null"
      ]
     },
     "proxy_protocol": {
      "type": "boolean"
     }
    }
   },
   "ListenerSpec": {
    "description": "One listener, as written in `[[listeners]]`.",
    "type": "object",
    "properties": {
     "name": {
      "description": "Name shown in the dashboard, logs and `$SYS`; ACL rules can match on it.\nDefault: `<type>-<index>`.",
      "type": [
       "string",
       "null"
      ]
     },
     "bind": {
      "description": "Address and port to listen on, e.g. `0.0.0.0:1883`. Required except for `type = \"unix\"`.",
      "type": "string"
     },
     "type": {
      "description": "Transport: `tcp`, `tls`, `ws` (WebSocket), `wss` (WebSocket over TLS),\n`unix` (Unix domain socket) or `quic` (MQTT over QUIC, needs the `quic` build feature).",
      "type": "string",
      "default": "tcp",
      "enum": [
       "tcp",
       "tls",
       "ws",
       "wss",
       "unix",
       "quic"
      ]
     },
     "path": {
      "description": "WebSocket path for `ws` and `wss`. Default `/mqtt`.",
      "type": [
       "string",
       "null"
      ]
     },
     "socket": {
      "description": "Socket file for `type = \"unix\"`.",
      "type": [
       "string",
       "null"
      ]
     },
     "mode": {
      "description": "Socket file permissions for `type = \"unix\"`, e.g. `0o660`. Default `0o660`.",
      "type": [
       "integer",
       "null"
      ],
      "format": "uint32",
      "minimum": 0
     },
     "proxy_protocol": {
      "description": "Expect a PROXY protocol v1/v2 header on every connection (behind HAProxy,\nAWS NLB and similar), so the real client address is used for bans, ACLs and logs.",
      "type": "boolean"
     },
     "cert": {
      "description": "Server certificate chain (PEM) for `tls`, `wss` and `quic`.",
      "type": [
       "string",
       "null"
      ]
     },
     "key": {
      "description": "Private key (PEM) for `cert`.",
      "type": [
       "string",
       "null"
      ]
     },
     "client_ca": {
      "description": "CA bundle (PEM) that client certificates must chain to (mutual TLS).",
      "type": [
       "string",
       "null"
      ]
     },
     "require_client_cert": {
      "description": "Refuse clients without a valid certificate. Needs `client_ca`.",
      "type": "boolean"
     },
     "max_connections": {
      "description": "Connection limit for this listener. Default: only the broker-wide `max_connections`.",
      "type": [
       "integer",
       "null"
      ],
      "format": "uint",
      "minimum": 0
     },
     "enabled": {
      "description": "Set to false to keep the listener defined but not accept connections.",
      "type": "boolean",
      "default": true
     },
     "tcp": {
      "description": "TCP socket options (`tcp`, `tls`, `ws` and `wss` listeners).",
      "anyOf": [
       {
        "$ref": "#/components/schemas/TcpSpec"
       },
       {
        "type": "null"
       }
      ]
     }
    },
    "additionalProperties": false
   },
   "ListenerSpecView": {
    "allOf": [
     {
      "$ref": "#/components/schemas/ListenerSpec"
     },
     {
      "type": "object",
      "properties": {
       "running": {
        "type": "boolean"
       },
       "enabled": {
        "type": "boolean"
       },
       "live": {
        "oneOf": [
         {
          "$ref": "#/components/schemas/ListenerLive"
         },
         {
          "type": "null"
         }
        ]
       }
      }
     }
    ]
   },
   "Listeners": {
    "type": "object",
    "properties": {
     "items": {
      "type": "array",
      "items": {
       "$ref": "#/components/schemas/ListenerLive"
      }
     },
     "specs": {
      "type": "array",
      "items": {
       "$ref": "#/components/schemas/ListenerSpecView"
      }
     },
     "editable": {
      "type": "boolean"
     },
     "saved_to": {
      "type": [
       "string",
       "null"
      ]
     }
    }
   },
   "LogLine": {
    "type": "object",
    "properties": {
     "ts": {
      "type": "integer"
     },
     "level": {
      "enum": [
       "error",
       "warn",
       "info",
       "debug",
       "trace"
      ]
     },
     "target": {
      "type": "string"
     },
     "message": {
      "type": "string"
     }
    }
   },
   "McpConfig": {
    "description": "The `[mcp]` section: a Model Context Protocol server so AI agents can inspect\n(and, if allowed, operate) the broker.",
    "type": "object",
    "properties": {
     "bind": {
      "description": "Address and port of the MCP endpoint (streamable HTTP).",
      "type": "string",
      "default": "127.0.0.1:8765"
     },
     "path": {
      "description": "URL path of the endpoint.",
      "type": "string",
      "default": "/mcp"
     },
     "token": {
      "description": "Bearer token clients must send (required, at least 16 characters).",
      "type": "string",
      "default": ""
     },
     "allowed_origins": {
      "description": "Browser origins allowed to call the endpoint. Requests without an\n`Origin` header (CLI and desktop clients) are always accepted.",
      "type": "array",
      "items": {
       "type": "string"
      },
      "default": []
     },
     "read_allow": {
      "description": "Topic filters the read tools (retained messages, live samples) may use.",
      "type": "array",
      "items": {
       "type": "string"
      },
      "default": [
       "#"
      ]
     },
     "allow_publish": {
      "description": "Offer the `publish` tool.",
      "type": "boolean",
      "default": false
     },
     "publish_allow": {
      "description": "Topic filters `publish` may write to.",
      "type": "array",
      "items": {
       "type": "string"
      },
      "default": []
     },
     "allow_admin": {
      "description": "Offer admin tools: disconnecting clients, bans and ACL rules.",
      "type": "boolean",
      "default": false
     },
     "max_sample_messages": {
      "description": "Most messages one live sample may collect.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 200
     },
     "max_sample_ms": {
      "description": "Longest a live sample may run, in milliseconds.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 10000
     },
     "max_payload_bytes": {
      "description": "Payload bytes returned per message; longer payloads are truncated.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 4096
     },
     "cert": {
      "description": "Serve HTTPS with this certificate chain (PEM).",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "key": {
      "description": "Private key (PEM) for `cert`.",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "client_ca": {
      "description": "Also require client certificates signed by this CA (mutual TLS).",
      "type": [
       "string",
       "null"
      ],
      "default": null
     }
    },
    "additionalProperties": false
   },
   "Me": {
    "type": "object",
    "properties": {
     "username": {
      "type": "string"
     },
     "role": {
      "enum": [
       "admin",
       "viewer"
      ]
     }
    }
   },
   "Message": {
    "type": "object",
    "properties": {
     "topic": {
      "type": "string"
     },
     "qos": {
      "type": "integer"
     },
     "retain": {
      "type": "boolean"
     },
     "from": {
      "type": "string"
     },
     "size": {
      "type": "integer"
     },
     "payload": {
      "type": "string"
     },
     "encoding": {
      "enum": [
       "utf8",
       "base64"
      ]
     },
     "truncated": {
      "type": "boolean"
     },
     "age_secs": {
      "type": "integer"
     },
     "ts": {
      "type": "integer"
     },
     "content_type": {
      "type": [
       "string",
       "null"
      ]
     },
     "user_properties": {
      "type": "array",
      "items": {
       "type": "array",
       "items": {
        "type": "string"
       }
      }
     }
    }
   },
   "Metrics": {
    "type": "object",
    "properties": {
     "range": {
      "type": "string"
     },
     "range_ms": {
      "type": "integer"
     },
     "from": {
      "type": "integer"
     },
     "to": {
      "type": "integer"
     },
     "tier": {
      "enum": [
       "raw",
       "1m",
       "5m"
      ]
     },
     "step_secs": {
      "type": "integer"
     },
     "interval_secs": {
      "type": "integer"
     },
     "days_kept": {
      "type": "integer"
     },
     "stored": {
      "type": "boolean",
      "description": "History is kept on disk (`metrics_path`)."
     },
     "points": {
      "type": "array",
      "items": {
       "$ref": "#/components/schemas/MetricsPoint"
      }
     }
    }
   },
   "MetricsPoint": {
    "type": "object",
    "properties": {
     "t": {
      "type": "integer",
      "description": "Start of the bucket, unix ms."
     },
     "connected": {
      "type": "integer"
     },
     "connected_max": {
      "type": "integer"
     },
     "sessions": {
      "type": "integer"
     },
     "subscriptions": {
      "type": "integer"
     },
     "retained": {
      "type": "integer"
     },
     "msgs_in": {
      "type": "number",
      "description": "Average per second over the bucket."
     },
     "msgs_out": {
      "type": "number",
      "description": "Average per second over the bucket."
     },
     "bytes_in": {
      "type": "number",
      "description": "Average per second over the bucket."
     },
     "bytes_out": {
      "type": "number",
      "description": "Average per second over the bucket."
     },
     "dropped": {
      "type": "number",
      "description": "Average per second over the bucket."
     },
     "no_subscribers": {
      "type": "number",
      "description": "Average per second over the bucket."
     },
     "dropped_total": {
      "type": "integer"
     },
     "msgs_in_total": {
      "type": "integer"
     },
     "msgs_out_total": {
      "type": "integer"
     },
     "drops": {
      "type": "object",
      "additionalProperties": {
       "type": "number"
      },
      "description": "Per reason, per second."
     },
     "drops_total": {
      "type": "object",
      "additionalProperties": {
       "type": "integer"
      },
      "description": "Per reason, count in the bucket."
     }
    }
   },
   "MqttBridgeConfig": {
    "description": "Settings for `type = \"mqtt\"`.",
    "type": "object",
    "properties": {
     "address": {
      "description": "Upstream broker as `host:port`.",
      "type": "string"
     },
     "client_id": {
      "description": "Client id used upstream (persistent session).",
      "type": "string"
     },
     "username": {
      "description": "Upstream username.",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "password": {
      "description": "Upstream password.",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "keep_alive": {
      "description": "Keepalive in seconds.",
      "type": "integer",
      "format": "uint16",
      "minimum": 0,
      "maximum": 65535,
      "default": 30
     },
     "qos": {
      "description": "Send every message with this QoS (0-2) instead of its own.",
      "type": [
       "integer",
       "null"
      ],
      "format": "uint8",
      "minimum": 0,
      "maximum": 255,
      "default": null
     },
     "topic_prefix": {
      "description": "Prepended to every forwarded topic, e.g. `site-a/`.",
      "type": "string",
      "default": ""
     },
     "buffer": {
      "description": "Messages buffered while upstream is down; the oldest are dropped beyond it.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 100000
     },
     "inflight": {
      "description": "Unacknowledged QoS 1/2 messages in flight upstream.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 256
     },
     "protocol": {
      "description": "4 = MQTT 3.1.1, 5 = MQTT 5 (forwards user properties and other MQTT 5 properties).",
      "type": "integer",
      "format": "uint8",
      "minimum": 0,
      "maximum": 255,
      "default": 4
     }
    },
    "required": [
     "address",
     "client_id"
    ]
   },
   "MqttSettings": {
    "description": "Every live MQTT setting. Durations are whole seconds.",
    "type": "object",
    "properties": {
     "max_packet_size": {
      "description": "Largest MQTT packet accepted, in bytes.",
      "type": "integer",
      "format": "uint",
      "minimum": 0
     },
     "max_client_id_len": {
      "description": "Longest client id accepted (at least 23).",
      "type": "integer",
      "format": "uint",
      "minimum": 0
     },
     "max_topic_levels": {
      "description": "Most levels in a topic name or filter.",
      "type": "integer",
      "format": "uint",
      "minimum": 0
     },
     "max_qos": {
      "description": "Highest QoS accepted for publishes and granted to subscriptions (0-2).",
      "type": "integer",
      "format": "uint8",
      "minimum": 0,
      "maximum": 255
     },
     "topic_alias_maximum": {
      "description": "Topic aliases accepted from MQTT 5 clients (0 = none).",
      "type": "integer",
      "format": "uint16",
      "minimum": 0,
      "maximum": 65535
     },
     "retain_available": {
      "description": "Retained messages are supported.",
      "type": "boolean"
     },
     "wildcard_subscription": {
      "description": "Wildcard (`+`, `#`) subscriptions are allowed.",
      "type": "boolean"
     },
     "shared_subscription": {
      "description": "Shared subscriptions (`$share/<group>/...`) are allowed.",
      "type": "boolean"
     },
     "allow_dollar_publish": {
      "description": "Clients may publish to `$` topics.",
      "type": "boolean"
     },
     "allow_anonymous": {
      "description": "Clients may connect without a username.",
      "type": "boolean"
     },
     "max_connections": {
      "description": "Connections accepted at once, over all listeners.",
      "type": "integer",
      "format": "uint",
      "minimum": 0
     },
     "idle_timeout_secs": {
      "description": "Seconds a new connection may take to send CONNECT (and finish TLS).",
      "type": "integer",
      "format": "uint64",
      "minimum": 0
     },
     "keep_alive_multiplier": {
      "description": "A client is disconnected after keepalive × this without a packet.",
      "type": "number",
      "format": "float"
     },
     "max_keep_alive": {
      "description": "Cap on the keepalive clients may ask for, in seconds (0 = accept any).",
      "type": "integer",
      "format": "uint16",
      "minimum": 0,
      "maximum": 65535
     },
     "max_inflight": {
      "description": "Unacknowledged outbound QoS 1/2 messages per client (inflight window).",
      "type": "integer",
      "format": "uint16",
      "minimum": 0,
      "maximum": 65535
     },
     "receive_maximum": {
      "description": "Inbound QoS 2 messages awaiting PUBREL per client (MQTT 5 Receive Maximum).",
      "type": "integer",
      "format": "uint16",
      "minimum": 0,
      "maximum": 65535
     },
     "max_queued": {
      "description": "Messages queued per session (like EMQX's max mailbox size / max_mqueue_len).",
      "type": "integer",
      "format": "uint",
      "minimum": 0
     },
     "max_queued_bytes": {
      "description": "Payload bytes queued per session, 0 = no limit (like EMQX's max heap size).",
      "type": "integer",
      "format": "uint",
      "minimum": 0
     },
     "queue_qos0": {
      "description": "Queue QoS 0 messages for offline persistent sessions too.",
      "type": "boolean"
     },
     "session_expiry_secs": {
      "description": "Session lifetime for MQTT 3.1.1 clients with clean_session = false, in seconds.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0
     },
     "max_session_expiry_secs": {
      "description": "Upper bound for the MQTT 5 Session Expiry Interval, in seconds.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0
     },
     "max_subscriptions_per_client": {
      "description": "Subscriptions per client.",
      "type": "integer",
      "format": "uint",
      "minimum": 0
     },
     "max_sessions": {
      "description": "Sessions (connected and persisted).",
      "type": "integer",
      "format": "uint",
      "minimum": 0
     },
     "max_retained": {
      "description": "Retained messages stored.",
      "type": "integer",
      "format": "uint",
      "minimum": 0
     },
     "max_retained_payload": {
      "description": "Retained messages with a larger payload are delivered but not stored (0 = no limit).",
      "type": "integer",
      "format": "uint",
      "minimum": 0
     },
     "sys_interval_secs": {
      "description": "Seconds between `$SYS/broker/...` updates (0 = off).",
      "type": "integer",
      "format": "uint64",
      "minimum": 0
     },
     "delayed_enabled": {
      "description": "Accept `$delayed/<seconds>/<topic>`.",
      "type": "boolean"
     },
     "delayed_max_secs": {
      "description": "Longest delay, in seconds.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0
     },
     "delayed_max_messages": {
      "description": "Delayed messages waiting at once.",
      "type": "integer",
      "format": "uint",
      "minimum": 0
     },
     "write_timeout_secs": {
      "description": "Disconnect a client whose socket accepts no data for this many seconds (0 = never).",
      "type": "integer",
      "format": "uint64",
      "minimum": 0
     },
     "flapping": {
      "description": "Flapping detection: ban a client id that reconnects too often.",
      "$ref": "#/components/schemas/Flapping"
     },
     "auth_failures": {
      "description": "Ban a source IP after repeated failed logins.",
      "$ref": "#/components/schemas/AuthFailures"
     },
     "slow_subscriber": {
      "description": "Act on subscribers that cannot keep up.",
      "$ref": "#/components/schemas/SlowSubscriber"
     }
    },
    "additionalProperties": false,
    "required": [
     "max_packet_size",
     "max_client_id_len",
     "max_topic_levels",
     "max_qos",
     "topic_alias_maximum",
     "retain_available",
     "wildcard_subscription",
     "shared_subscription",
     "allow_dollar_publish",
     "allow_anonymous",
     "max_connections",
     "idle_timeout_secs",
     "keep_alive_multiplier",
     "max_keep_alive",
     "max_inflight",
     "receive_maximum",
     "max_queued",
     "max_queued_bytes",
     "queue_qos0",
     "session_expiry_secs",
     "max_session_expiry_secs",
     "max_subscriptions_per_client",
     "max_sessions",
     "max_retained",
     "max_retained_payload",
     "sys_interval_secs",
     "delayed_enabled",
     "delayed_max_secs",
     "delayed_max_messages",
     "write_timeout_secs",
     "flapping",
     "auth_failures",
     "slow_subscriber"
    ]
   },
   "MqttSnConfig": {
    "description": "The `[mqttsn]` section: an MQTT-SN v1.2 gateway over UDP for battery and radio sensors.",
    "type": "object",
    "properties": {
     "bind": {
      "description": "UDP address and port.",
      "type": "string",
      "default": "0.0.0.0:1884"
     },
     "gateway_id": {
      "description": "Gateway id sent in ADVERTISE and GWINFO.",
      "type": "integer",
      "format": "uint8",
      "minimum": 0,
      "maximum": 255,
      "default": 1
     },
     "listener_name": {
      "description": "Listener name shown in the dashboard and to ACL rules.",
      "type": "string",
      "default": "mqttsn"
     },
     "predefined": {
      "description": "Predefined topic ids known to clients in advance: `{ \"1\" = \"plant/line1/temp\" }`.",
      "type": "object",
      "additionalProperties": {
       "type": "string"
      },
      "default": {}
     },
     "max_clients": {
      "description": "Most MQTT-SN clients at once.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 10000
     },
     "max_qos": {
      "description": "Highest QoS granted to subscriptions (0, 1 or 2).",
      "type": "integer",
      "format": "uint8",
      "minimum": 0,
      "maximum": 255,
      "default": 1
     },
     "retry_ms": {
      "description": "Retransmit an unacknowledged gateway message after this many milliseconds.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 10000
     },
     "max_retries": {
      "description": "Retransmissions before the client is considered lost.",
      "type": "integer",
      "format": "uint32",
      "minimum": 0,
      "default": 5
     },
     "advertise_addr": {
      "description": "Send ADVERTISE to this address (e.g. a broadcast address) every `advertise_secs`.",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "advertise_secs": {
      "description": "Seconds between ADVERTISE messages (0 = never).",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 0
     },
     "allow_qos_minus_one": {
      "description": "Accept PUBLISH with QoS -1 (no connection) on predefined and short topics.",
      "type": "boolean",
      "default": true
     }
    },
    "additionalProperties": false
   },
   "Ok": {
    "type": "object",
    "properties": {
     "ok": {
      "type": "boolean"
     },
     "saved": {
      "type": "boolean",
      "description": "Written to the runtime file (`runtime.json`)."
     }
    }
   },
   "Overview": {
    "type": "object",
    "properties": {
     "version": {
      "type": "string"
     },
     "node": {
      "type": [
       "string",
       "null"
      ]
     },
     "uptime_secs": {
      "type": "integer"
     },
     "persistence": {
      "type": "boolean"
     },
     "tls": {
      "type": "object",
      "properties": {
       "key_exchange": {
        "enum": [
         "classic",
         "hybrid",
         "pq_only"
        ],
        "description": "TLS key exchange of this broker: hybrid and pq_only use the post-quantum X25519MLKEM768."
       },
       "pq_available": {
        "type": "boolean",
        "description": "Built with post-quantum support (the pq feature)."
       }
      }
     },
     "stats": {
      "$ref": "#/components/schemas/Stats"
     },
     "rates": {
      "$ref": "#/components/schemas/Rates"
     },
     "bans": {
      "type": "integer"
     },
     "listeners": {
      "type": "array",
      "items": {
       "$ref": "#/components/schemas/ListenerLive"
      }
     },
     "cluster": {
      "$ref": "#/components/schemas/ClusterLive"
     },
     "features": {
      "type": "object",
      "properties": {
       "acl": {
        "type": "boolean"
       },
       "sparkplug": {
        "type": "boolean"
       },
       "rules": {
        "type": "boolean"
       }
      }
     }
    }
   },
   "Peer": {
    "type": "object",
    "properties": {
     "address": {
      "type": "string"
     },
     "node": {
      "type": [
       "string",
       "null"
      ]
     },
     "connected": {
      "type": "boolean"
     },
     "routes": {
      "type": "integer"
     },
     "forwarded": {
      "type": "integer"
     },
     "dropped": {
      "type": "integer"
     },
     "queued": {
      "type": "integer"
     }
    }
   },
   "Permission": {
    "description": "Allow or deny.",
    "type": "string",
    "enum": [
     "allow",
     "deny"
    ]
   },
   "PersistenceSection": {
    "description": "The `[persistence]` section.",
    "type": "object",
    "properties": {
     "path": {
      "description": "Database file (redb), created with its directory if missing. Its\ndirectory also holds `runtime.json` and `metrics.redb` by default.",
      "type": "string"
     },
     "flush_interval_ms": {
      "description": "Group commit: a change is written at most this many milliseconds after it was made.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 20
     },
     "max_batch": {
      "description": "Commit early once this many changes are pending.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 4096
     },
     "fsync": {
      "description": "fsync every commit. Off is faster; commits are then made durable at\nleast once a second, so a crash can lose up to a second of changes.",
      "type": "boolean",
      "default": true
     }
    },
    "additionalProperties": false,
    "required": [
     "path"
    ]
   },
   "ProtectionSection": {
    "description": "The `[protection]` section.",
    "type": "object",
    "properties": {
     "write_timeout_secs": {
      "description": "Disconnect a client whose socket accepts no data for this many seconds (0 = never).",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 60
     },
     "flapping": {
      "description": "Ban clients that reconnect too often. Off unless present.",
      "anyOf": [
       {
        "$ref": "#/components/schemas/FlappingSection"
       },
       {
        "type": "null"
       }
      ]
     },
     "auth_failures": {
      "description": "Ban source IPs after repeated failed logins. Off unless present.",
      "anyOf": [
       {
        "$ref": "#/components/schemas/AuthFailuresSection"
       },
       {
        "type": "null"
       }
      ]
     },
     "slow_subscriber": {
      "description": "Act on subscribers that cannot keep up. Off unless present.",
      "anyOf": [
       {
        "$ref": "#/components/schemas/SlowSection"
       },
       {
        "type": "null"
       }
      ]
     }
    },
    "additionalProperties": false
   },
   "Rates": {
    "type": "object",
    "properties": {
     "msgs_in": {
      "type": "number",
      "description": "per second"
     },
     "msgs_out": {
      "type": "number",
      "description": "per second"
     },
     "bytes_in": {
      "type": "number",
      "description": "per second"
     },
     "bytes_out": {
      "type": "number",
      "description": "per second"
     },
     "dropped": {
      "type": "number",
      "description": "per second"
     },
     "no_subscribers": {
      "type": "number",
      "description": "per second"
     },
     "drops": {
      "type": "object",
      "additionalProperties": {
       "type": "number"
      },
      "description": "Per drop reason, per second."
     }
    }
   },
   "RedirectSection": {
    "description": "The `[redirect]` section. MQTT 3.1.1 clients are refused with \"server unavailable\".",
    "type": "object",
    "properties": {
     "server_reference": {
      "description": "Where MQTT 5 clients are sent, e.g. `mqtt-b.example.com:1883`.",
      "type": "string"
     },
     "permanent": {
      "description": "Tell clients the move is permanent (\"server moved\") rather than temporary.",
      "type": "boolean",
      "default": false
     }
    },
    "additionalProperties": false,
    "required": [
     "server_reference"
    ]
   },
   "RestorePlan": {
    "type": "object",
    "properties": {
     "created_at": {
      "type": "string"
     },
     "broker_version": {
      "type": "string"
     },
     "node": {
      "type": [
       "string",
       "null"
      ]
     },
     "sections": {
      "type": "array",
      "items": {
       "$ref": "#/components/schemas/RestoreSection"
      }
     }
    }
   },
   "RestoreSection": {
    "type": "object",
    "properties": {
     "id": {
      "enum": [
       "settings",
       "auth",
       "rules",
       "dashboard_users",
       "network",
       "bans",
       "retained",
       "logs"
      ]
     },
     "title": {
      "type": "string"
     },
     "detail": {
      "type": "string"
     },
     "when": {
      "type": "string"
     },
     "available": {
      "type": "boolean"
     },
     "selected": {
      "type": "boolean"
     }
    }
   },
   "RewriteSection": {
    "description": "A topic rewrite rule (`[[rewrite]]`). In `dest`, `{1}`, `{2}`, ... are the\nlevels matched by the wildcards of `source`, and `{client_id}` / `{username}`\nare the client's.",
    "type": "object",
    "properties": {
     "action": {
      "description": "Apply to `publish` topics, `subscribe` filters or `all`.",
      "type": "string",
      "default": "all",
      "enum": [
       "publish",
       "subscribe",
       "all"
      ]
     },
     "source": {
      "description": "MQTT topic filter to match, e.g. `legacy/+/temp`.",
      "type": "string"
     },
     "dest": {
      "description": "Replacement, e.g. `plant/{1}/temperature`.",
      "type": "string"
     }
    },
    "additionalProperties": false,
    "required": [
     "source",
     "dest"
    ]
   },
   "Role": {
    "description": "What a dashboard user or API token may do.",
    "oneOf": [
     {
      "description": "Can change everything the dashboard offers.",
      "type": "string",
      "const": "admin"
     },
     {
      "description": "Read-only.",
      "type": "string",
      "const": "viewer"
     }
    ]
   },
   "RuleConfig": {
    "description": "A rule (`[[rules]]`): an SQL statement over messages, and what to do with its output.",
    "type": "object",
    "properties": {
     "name": {
      "description": "Rule name (logs, statistics).",
      "type": "string"
     },
     "sql": {
      "description": "`SELECT ... FROM \"topic/filter\" WHERE ...`; see the rule engine docs.",
      "type": "string"
     },
     "enabled": {
      "description": "Set to false to keep the rule but not run it.",
      "type": "boolean",
      "default": true
     },
     "actions": {
      "description": "Actions for each output row (`[[rules.actions]]`).",
      "type": "array",
      "items": {
       "$ref": "#/components/schemas/ActionConfig"
      },
      "default": []
     }
    },
    "required": [
     "name",
     "sql"
    ]
   },
   "RuleTest": {
    "type": "object",
    "properties": {
     "sql": {
      "type": "string"
     },
     "topic": {
      "type": "string"
     },
     "payload": {
      "type": "string",
      "description": "Message payload as text (JSON or not)."
     },
     "clientid": {
      "type": "string"
     },
     "username": {
      "type": [
       "string",
       "null"
      ]
     },
     "qos": {
      "type": "integer"
     },
     "retain": {
      "type": "boolean"
     },
     "actions": {
      "type": "array",
      "items": {
       "$ref": "#/components/schemas/ActionConfig"
      }
     }
    },
    "required": [
     "sql",
     "topic"
    ]
   },
   "RuleTestResult": {
    "type": "object",
    "properties": {
     "matched": {
      "type": "boolean",
      "description": "The topic matched FROM."
     },
     "passed": {
      "type": "boolean",
      "description": "WHERE held."
     },
     "output": {
      "description": "What actions receive."
     },
     "actions": {
      "type": "array",
      "items": {
       "type": "string"
      }
     }
    }
   },
   "RuleView": {
    "allOf": [
     {
      "$ref": "#/components/schemas/RuleConfig"
     },
     {
      "type": "object",
      "properties": {
       "matched": {
        "type": "integer"
       },
       "passed": {
        "type": "integer"
       },
       "actions_ok": {
        "type": "integer"
       },
       "actions_failed": {
        "type": "integer"
       }
      }
     }
    ]
   },
   "Settings": {
    "type": "object",
    "properties": {
     "settings": {
      "$ref": "#/components/schemas/MqttSettings"
     },
     "defaults": {
      "$ref": "#/components/schemas/MqttSettings"
     },
     "saved_to": {
      "type": [
       "string",
       "null"
      ]
     }
    }
   },
   "SlowSection": {
    "description": "`[protection.slow_subscriber]`.",
    "type": "object",
    "properties": {
     "max_backlog": {
      "description": "Messages queued for a client above which it counts as slow.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 5000
     },
     "ack_timeout_secs": {
      "description": "In-flight messages unacknowledged for this many seconds count as slow.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 60
     },
     "grace_secs": {
      "description": "Seconds a client must stay slow before `action` is taken.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 10
     },
     "action": {
      "description": "`warn` (log and count), `disconnect` or `ban`.",
      "type": "string",
      "default": "disconnect",
      "enum": [
       "warn",
       "disconnect",
       "ban"
      ]
     },
     "ban_secs": {
      "description": "Ban length in seconds for `action = \"ban\"`.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 300
     }
    },
    "additionalProperties": false
   },
   "SlowSubscriber": {
    "description": "Slow-subscriber protection.",
    "type": "object",
    "properties": {
     "enabled": {
      "description": "Detect slow subscribers.",
      "type": "boolean"
     },
     "max_backlog": {
      "description": "Queued messages above which a client counts as slow.",
      "type": "integer",
      "format": "uint",
      "minimum": 0
     },
     "ack_timeout_secs": {
      "description": "In-flight messages unacknowledged this long count as slow, seconds.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0
     },
     "grace_secs": {
      "description": "How long a client must stay slow before acting, seconds.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0
     },
     "action": {
      "description": "`warn`, `disconnect` or `ban`.",
      "type": "string"
     },
     "ban_secs": {
      "description": "Ban length for `action = \"ban\"`, seconds.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0
     }
    },
    "additionalProperties": false,
    "required": [
     "enabled",
     "max_backlog",
     "ack_timeout_secs",
     "grace_secs",
     "action",
     "ban_secs"
    ]
   },
   "SparkplugConfig": {
    "description": "The `[sparkplug]` section: Sparkplug B awareness (edge node state, metrics as plain topics).",
    "type": "object",
    "properties": {
     "state_prefix": {
      "description": "Prefix for the retained JSON state of each edge node and device.",
      "type": "string",
      "default": "$sparkplug/state"
     },
     "events_topic": {
      "description": "Topic for diagnostic events (sequence gaps, stale deaths, decode errors).",
      "type": "string",
      "default": "$sparkplug/events"
     },
     "json_prefix": {
      "description": "Mirror every Sparkplug message as JSON under this prefix. Off when unset.",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "metric_prefix": {
      "description": "Publish each metric to `<prefix>/<group>/<edge>[/<device>]/<metric>`\n(a Unified Namespace). Off when unset.",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "retain_metrics": {
      "description": "Retain the per-metric messages.",
      "type": "boolean",
      "default": true
     },
     "rebirth_on_error": {
      "description": "Send `Node Control/Rebirth` when an edge node's state is inconsistent.",
      "type": "boolean",
      "default": true
     },
     "rebirth_interval_secs": {
      "description": "Minimum seconds between rebirth requests to the same edge node.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 30
     },
     "validate_payloads": {
      "description": "Drop `spBv1.0` messages (except STATE) whose payload is not valid\nSparkplug protobuf. Decodes on the publish path.",
      "type": "boolean",
      "default": false
     },
     "queue": {
      "description": "Messages buffered for the Sparkplug worker before new ones are dropped.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 65536
     },
     "max_nodes": {
      "description": "Edge nodes tracked; messages for further new nodes are ignored.",
      "type": "integer",
      "format": "uint",
      "minimum": 0,
      "default": 100000
     }
    },
    "additionalProperties": false
   },
   "Stats": {
    "type": "object",
    "properties": {
     "connected": {
      "type": "integer"
     },
     "connections_total": {
      "type": "integer"
     },
     "sessions": {
      "type": "integer"
     },
     "subscriptions": {
      "type": "integer"
     },
     "msgs_in": {
      "type": "integer"
     },
     "msgs_out": {
      "type": "integer"
     },
     "bytes_in": {
      "type": "integer"
     },
     "bytes_out": {
      "type": "integer"
     },
     "dropped": {
      "type": "integer"
     },
     "no_subscribers": {
      "type": "integer"
     },
     "delayed": {
      "type": "integer"
     },
     "slow_subscribers": {
      "type": "integer"
     },
     "refused_banned": {
      "type": "integer"
     },
     "retained": {
      "type": "integer",
      "description": "Retained messages, not counting the broker's own `$SYS/...` status topics."
     },
     "retained_sys": {
      "type": "integer",
      "description": "Retained `$SYS/...` status topics published by the broker."
     }
    }
   },
   "Subscription": {
    "type": "object",
    "properties": {
     "filter": {
      "type": "string"
     },
     "qos": {
      "type": "integer"
     },
     "no_local": {
      "type": "boolean"
     },
     "retain_as_published": {
      "type": "boolean"
     },
     "retain_handling": {
      "type": "integer"
     },
     "subscription_id": {
      "type": [
       "integer",
       "null"
      ]
     },
     "shared": {
      "type": "boolean"
     }
    }
   },
   "TcpSpec": {
    "description": "TCP socket options of a listener: `[listeners.tcp]` after its `[[listeners]]`\nentry, or `tcp = { nodelay = true, keepalive_idle_secs = 30 }` inside it.\nLeave a key out for the default.",
    "type": "object",
    "properties": {
     "nodelay": {
      "description": "TCP_NODELAY: send small packets at once instead of batching them (Nagle). Default true.",
      "type": [
       "boolean",
       "null"
      ],
      "default": true
     },
     "keepalive": {
      "description": "TCP keepalive probes, which find dead peers that MQTT keep-alive misses\n(clients with keep-alive 0, connections cut by NAT). Default true.",
      "type": [
       "boolean",
       "null"
      ],
      "default": true
     },
     "keepalive_idle_secs": {
      "description": "Seconds of silence before the first keepalive probe. Default 60.",
      "type": [
       "integer",
       "null"
      ],
      "format": "uint64",
      "minimum": 0,
      "default": 60
     },
     "keepalive_interval_secs": {
      "description": "Seconds between keepalive probes. Default 15.",
      "type": [
       "integer",
       "null"
      ],
      "format": "uint64",
      "minimum": 0,
      "default": 15
     },
     "keepalive_probes": {
      "description": "Unanswered probes before the connection is dropped. Default 4\n(a dead peer is found after about 2 minutes).",
      "type": [
       "integer",
       "null"
      ],
      "format": "uint32",
      "minimum": 0,
      "default": 4
     },
     "send_buffer": {
      "description": "SO_SNDBUF in bytes. Default: the OS's (auto-tuned on Linux).",
      "type": [
       "integer",
       "null"
      ],
      "format": "uint",
      "minimum": 0
     },
     "recv_buffer": {
      "description": "SO_RCVBUF in bytes. Default: the OS's (auto-tuned on Linux).",
      "type": [
       "integer",
       "null"
      ],
      "format": "uint",
      "minimum": 0
     },
     "backlog": {
      "description": "Connections waiting to be accepted; raise it for connection storms\n(the OS caps it at `net.core.somaxconn`). Default 1024.",
      "type": [
       "integer",
       "null"
      ],
      "format": "uint32",
      "minimum": 0,
      "default": 1024
     },
     "reuse_port": {
      "description": "SO_REUSEPORT (Unix): let several processes listen on the same port. Default false.",
      "type": [
       "boolean",
       "null"
      ],
      "default": false
     },
     "linger_secs": {
      "description": "SO_LINGER in seconds: how long closing waits to send unsent data. `0` resets\nthe connection at once (no TIME_WAIT). Default: the OS's.",
      "type": [
       "integer",
       "null"
      ],
      "format": "uint64",
      "minimum": 0
     },
     "user_timeout_ms": {
      "description": "TCP_USER_TIMEOUT in milliseconds (Linux): drop a connection whose sent data\nstays unacknowledged this long. Default: the OS's.",
      "type": [
       "integer",
       "null"
      ],
      "format": "uint64",
      "minimum": 0
     }
    },
    "additionalProperties": false
   },
   "TlsSection": {
    "description": "The `[tls]` section.",
    "type": "object",
    "properties": {
     "key_exchange": {
      "description": "How TLS sessions agree on their keys, for TLS and QUIC listeners, cluster links, the dashboard and the MCP\nserver. `hybrid` adds the post-quantum ML-KEM-768 (FIPS 203) on top of X25519, so traffic recorded today\nstays private even against a future quantum computer, and clients without it still connect with X25519.\n`pq_only` refuses clients that cannot do ML-KEM and allows TLS 1.3 only. Outgoing webhooks never go\nbeyond `hybrid`, so they keep working with services that lack ML-KEM. Certificates are unchanged.",
      "$ref": "#/components/schemas/KeyExchangeOpt"
     }
    },
    "additionalProperties": false
   },
   "User": {
    "description": "An MQTT user (`[[auth.users]]`). Give one of `password_hash`, `password` or `password_sha256`.",
    "type": "object",
    "properties": {
     "username": {
      "description": "The MQTT username.",
      "type": "string"
     },
     "password": {
      "description": "Plain-text password (development only); stored as SCRAM credentials when persisted.",
      "type": [
       "string",
       "null"
      ]
     },
     "password_hash": {
      "description": "`SCRAM-SHA-256$<iter>:<salt>$<StoredKey>:<ServerKey>`, from\n`indimqd --password-hash '<password>'` (preferred).",
      "type": [
       "string",
       "null"
      ]
     },
     "password_sha256": {
      "description": "Legacy: hex(sha256(salt + password)). Works for CONNECT passwords, not\nfor SCRAM enhanced authentication.",
      "type": [
       "string",
       "null"
      ]
     },
     "salt": {
      "description": "Salt for `password_sha256`.",
      "type": "string"
     },
     "superuser": {
      "description": "Bypass ACL rules and allow the `$admin/auth/` API.",
      "type": "boolean"
     }
    },
    "additionalProperties": false,
    "required": [
     "username"
    ]
   },
   "UserSummary": {
    "type": "object",
    "properties": {
     "username": {
      "type": "string"
     },
     "superuser": {
      "type": "boolean"
     }
    }
   },
   "WebhookConfig": {
    "description": "Settings for `type = \"webhook\"`.",
    "type": "object",
    "properties": {
     "url": {
      "description": "`http(s)://host[:port]/path`.",
      "type": "string"
     },
     "ca_file": {
      "description": "Extra CA (PEM) trusted for `https://`, e.g. a private PKI.",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "client_cert": {
      "description": "Client certificate (PEM) for mutual TLS.",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "client_key": {
      "description": "Private key (PEM) for `client_cert`.",
      "type": [
       "string",
       "null"
      ],
      "default": null
     },
     "headers": {
      "description": "Extra HTTP headers, e.g. `{ Authorization = \"Bearer ...\" }`.",
      "type": "object",
      "additionalProperties": {
       "type": "string"
      },
      "default": {}
     },
     "timeout_ms": {
      "description": "Request timeout in milliseconds.",
      "type": "integer",
      "format": "uint64",
      "minimum": 0,
      "default": 5000
     },
     "content_type": {
      "description": "`Content-Type` of the request body.",
      "type": "string",
      "default": "application/json"
     }
    },
    "required": [
     "url"
    ]
   }
  }
 }
}
