import { test, expect, describe } from "vitest";
import { Deferred } from "../../../src/lib/deferred";

describe("Deferred", () => {
	test("creates a promise with external resolve", async () => {
		const deferred = new Deferred<number>();
		let resolved = false;

		deferred.promise.then((value) => {
			expect(value).toBe(42);
			resolved = true;
		});

		// Promise should not be resolved yet
		await new Promise((r) => setTimeout(r, 10));
		expect(resolved).toBe(false);

		// Resolve externally
		deferred.resolve(42);

		// Wait for promise to settle
		await deferred.promise;
		expect(resolved).toBe(true);
	});

	test("creates a promise with external reject", async () => {
		const deferred = new Deferred<number>();
		const error = new Error("test error");

		let rejected = false;
		deferred.promise.catch((err) => {
			expect(err).toBe(error);
			rejected = true;
		});

		// Promise should not be rejected yet
		await new Promise((r) => setTimeout(r, 10));
		expect(rejected).toBe(false);

		// Reject externally
		deferred.reject(error);

		// Wait for promise to settle
		await deferred.promise.catch(() => {});
		expect(rejected).toBe(true);
	});

	test("can be awaited directly", async () => {
		const deferred = new Deferred<string>();

		setTimeout(() => deferred.resolve("hello"), 10);

		const result = await deferred.promise;
		expect(result).toBe("hello");
	});
});
