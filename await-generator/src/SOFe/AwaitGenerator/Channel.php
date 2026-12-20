<?php

/*
 * await-generator
 *
 * Copyright (C) 2018 SOFe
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

declare(strict_types=1);

namespace SOFe\AwaitGenerator;

use Closure;
use Generator;
use function array_shift;
use function count;
use function spl_object_hash;

/**
 * A channel allows coroutines to communicate by sending and polling values in an FIFO stream.
 * @template T
 */
final class Channel{
	/** @var EmptyChannelState|SendingChannelState<T>|ReceivingChannelState<T> */
	private EmptyChannelState|SendingChannelState|ReceivingChannelState $state;

	public function __construct(){
		$this->state = new EmptyChannelState;
	}

	/**
	 * Sends a value to the channel,
	 * and wait until the value is received by the other side.
	 *
	 * @param T $value
	 * @return Generator<mixed, Await::RESOLVE|null|Await::RESOLVE_MULTI|Await::REJECT|Await::ONCE|Await::ALL|Await::RACE|Generator<mixed, mixed, mixed, mixed>, mixed, void>
	 */
	public function sendAndWait($value) : Generator{
		if($this->state instanceof ReceivingChannelState){
			$receiver = array_shift($this->state->queue);
			if($receiver === null){
				throw new AwaitException("Receiving channel state has no receivers");
			}
			if(count($this->state->queue) === 0){
				$this->state = new EmptyChannelState;
			}
			$receiver($value);
			return;
		}

		if($this->state instanceof EmptyChannelState){
			$this->state = new SendingChannelState;
		}

		try {
			// $key holds the object reference directly instead of the key to avoid GC causing spl_object_hash duplicate
			$key = null;

			yield from Await::promise(function($resolve) use($value, &$key){
				$key = $resolve;
				// string key, so that array_shift does not renumber it
				$this->enqueueSender(spl_object_hash($key), $value, $resolve);
			});
		} finally {
			if($key !== null) {
				$this->removeSender(spl_object_hash($key));
				// else, state already changed means our key has been shifted already.
			}
		}
	}

	/**
	 * Send a value to the channel
	 * without waiting for a receiver.
	 *
	 * This method always returns immediately.
	 * It is equivalent to calling `Await::g2c($channel->sendAndWait($value))`.
	 *
	 * @param T $value
	 */
	public function sendWithoutWait($value) : void{
		Await::g2c($this->sendAndWait($value));
	}

	/**
	 * Try to send a value to the channel if there is a receive waiting.
	 * Returns whether the value successfully sent.
	 *
	 * @param T $value
	 */
	public function trySend($value) : bool {
		if($this->state instanceof ReceivingChannelState) {
			$receiver = array_shift($this->state->queue);
			if($receiver === null){
				throw new AwaitException("Receiving channel state has no receivers");
			}
			if(count($this->state->queue) === 0){
				$this->state = new EmptyChannelState;
			}
			$receiver($value);
			return true;
		}

		return false;
	}

	/**
	 * Receive a value from the channel.
	 * Waits for a sender if there is currently no sender waiting.
	 *
	 * @return Generator<mixed, Await::RESOLVE|null|Await::RESOLVE_MULTI|Await::REJECT|Await::ONCE|Await::ALL|Await::RACE|Generator<mixed, mixed, mixed, mixed>, mixed, T>
	 */
	public function receive() : Generator{
		if($this->state instanceof SendingChannelState){
			$senderEntry = array_shift($this->state->queue);
			if($senderEntry === null){
				throw new AwaitException("Sending channel state has no senders");
			}
			[$value, $sender] = $senderEntry;
			if(count($this->state->queue) === 0){
				$this->state = new EmptyChannelState;
			}
			$sender();
			return $value;
		}

		if($this->state instanceof EmptyChannelState){
			$this->state = new ReceivingChannelState;
		}

		try {
			// $key holds the object reference directly instead of the key to avoid GC causing spl_object_hash duplicate
			$key = null;

			return yield from Await::promise(function($resolve) use(&$key){
				$key = $resolve;
				// string key, so that array_shift does not renumber it
				$this->enqueueReceiver(spl_object_hash($key), $resolve);
			});
		} finally {
			if($key !== null) {
				$this->removeReceiver(spl_object_hash($key));
				// else, state already changed means our key has been shifted already.
			}
		}
	}

	/**
	 * Try to receive a value from the channel if there is a sender waiting.
	 * Returns `$default` if there is no sender waiting.
	 *
	 * @template U
	 * @param U $default
	 *
	 * @return T|U
	 */
	public function tryReceiveOr($default) {
		if($this->state instanceof SendingChannelState) {
			$senderEntry = array_shift($this->state->queue);
			if($senderEntry === null){
				throw new AwaitException("Sending channel state has no senders");
			}
			[$value, $sender] = $senderEntry;
			if(count($this->state->queue) === 0){
				$this->state = new EmptyChannelState;
			}
			$sender();
			return $value;
		}

		return $default;
	}

	public function getSendQueueSize() : int {
		if($this->state instanceof SendingChannelState){
			return count($this->state->queue);
		}

		return 0;
	}

	public function getReceiveQueueSize() : int {
		if($this->state instanceof ReceivingChannelState){
			return count($this->state->queue);
		}

		return 0;
	}

	/**
	 * @param T $value
	 * @param Closure(): void $resolve
	 */
	private function enqueueSender(string $key, $value, Closure $resolve) : void{
		if(!$this->state instanceof SendingChannelState){
			throw new AwaitException("Channel state changed while adding a sender");
		}
		$this->state->queue[$key] = [$value, $resolve];
	}

	/** @param Closure(T): void $resolve */
	private function enqueueReceiver(string $key, Closure $resolve) : void{
		if(!$this->state instanceof ReceivingChannelState){
			throw new AwaitException("Channel state changed while adding a receiver");
		}
		$this->state->queue[$key] = $resolve;
	}

	private function removeSender(string $key) : void{
		if(!$this->state instanceof SendingChannelState){
			return;
		}
		unset($this->state->queue[$key]);
		if(count($this->state->queue) === 0){
			$this->state = new EmptyChannelState;
		}
	}

	private function removeReceiver(string $key) : void{
		if(!$this->state instanceof ReceivingChannelState){
			return;
		}
		unset($this->state->queue[$key]);
		if(count($this->state->queue) === 0){
			$this->state = new EmptyChannelState;
		}
	}
}
