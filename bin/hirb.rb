# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
puts <<EOF
  This file has been superseded by packaging our ruby files into a jar
  and using jruby's bootstrapping to invoke them. If you need to
  source this file for some reason it is now named 'jar-bootstrap.rb' and is
  located in the root of the file hbase-shell.jar and in the source tree at
  'hbase-shell/src/main/ruby'.
EOF
