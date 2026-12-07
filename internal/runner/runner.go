/*
 * Copyright 2025 CloudWeGo Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package runner

import (
	"context"
	"os"
	"strconv"

	bgopool "github.com/bytedance/gopkg/util/gopool"
	cgopool "github.com/cloudwego/gopkg/concurrency/gopool"
)

// RunTask runs the `f` in background, and `ctx` is optional.
// `ctx` is used to pass to underlying implementation
var RunTask func(ctx context.Context, f func())

func goRunTask(ctx context.Context, f func()) {
	go f()
}

func init() {
	// OnRequest is on the per-request hot path. The bytedance gopool starts a
	// new worker goroutine for every CtxGo call while any task is pending, so
	// a steady request stream grows a fresh goroutine stack for nearly every
	// request. The cloudwego gopool parks workers and reuses them instead,
	// which removes that stack-growth cost.
	// USE_CLOUDWEGO_GOPOOL=0 restores the previous bytedance-gopool behavior.
	useCloudWeGoGopool := true
	if value, ok := os.LookupEnv("USE_CLOUDWEGO_GOPOOL"); ok {
		useCloudWeGoGopool, _ = strconv.ParseBool(value)
	}
	if useCloudWeGoGopool {
		RunTask = cgopool.CtxGo
	} else {
		RunTask = bgopool.CtxGo
	}
}

// UseGoRunTask updates RunTask with goRunTask which creates
// a new goroutine for the given func, basically `go f()`
func UseGoRunTask() {
	RunTask = goRunTask
}

// SetPanicHandler sets the panic handler for the global pool.
func SetPanicHandler(f func(context.Context, interface{})) {
	bgopool.SetPanicHandler(f)
	cgopool.SetPanicHandler(f)
}
